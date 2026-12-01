// Copyright 2021-Present Datadog, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Parquet footer validation, column projection, and lock-free row-group work distribution.

use std::fs::File;
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};

use anyhow::{Context, bail, ensure};
use parquet::arrow::ProjectionMask;
use parquet::arrow::arrow_reader::{
    ArrowReaderMetadata, ParquetRecordBatchReader, ParquetRecordBatchReaderBuilder,
};
use quickwit_common::uri::{Protocol, Uri};
use quickwit_metastore::checkpoint::{PartitionId, SourceCheckpoint};

use super::json_encoder::record_batch_to_ndjson_docs;

/// Number of rows decoded per Arrow record batch.
pub(super) const BATCH_NUM_ROWS: usize = 8192;

/// Checkpoint partition of a row group, positioned at its number of rows read.
pub fn row_group_partition_id(file_uri: &Uri, row_group_idx: usize) -> PartitionId {
    PartitionId::from(format!("{file_uri}#row-group-{row_group_idx}"))
}

/// Validated Parquet file metadata and column projection.
///
/// Built upfront before `--overwrite` clears any existing index data, then converted into a
/// [`ParquetWorkPlan`] once the target checkpoint is known.
pub struct ParquetFileInfo {
    file_uri: Uri,
    filepath: PathBuf,
    arrow_metadata: ArrowReaderMetadata,
    projection: ProjectionMask,
    batch_num_rows: usize,
}

impl ParquetFileInfo {
    /// Reads the Parquet footer, validates `excluded_columns`, and checks JSON conversion of the
    /// first non-empty row. Performs blocking I/O.
    pub fn try_new(file_uri: Uri, excluded_columns: &[String]) -> anyhow::Result<Self> {
        Self::try_new_with_batch_num_rows(file_uri, excluded_columns, BATCH_NUM_ROWS)
    }

    pub(super) fn try_new_with_batch_num_rows(
        file_uri: Uri,
        excluded_columns: &[String],
        batch_num_rows: usize,
    ) -> anyhow::Result<Self> {
        if file_uri.protocol() != Protocol::File {
            bail!("Parquet input only supports local files, got `{file_uri}`");
        }
        let filepath = file_uri
            .filepath()
            .context("failed to extract file path from URI")?
            .to_path_buf();
        let file = File::open(&filepath)
            .with_context(|| format!("failed to open file `{}`", filepath.display()))?;
        let arrow_metadata = ArrowReaderMetadata::load(&file, Default::default())
            .with_context(|| format!("failed to read Parquet footer of `{file_uri}`"))?;
        let projection = column_projection(&arrow_metadata, excluded_columns)?;
        let file_info = Self {
            file_uri,
            filepath,
            arrow_metadata,
            projection,
            batch_num_rows,
        };
        // Reject an unsupported schema or compression codec before modifying the index or spawning
        // pipelines.
        let first_row_group_opt = (0..file_info.num_row_groups())
            .find(|&row_group_idx| file_info.row_group_num_rows(row_group_idx) > 0);
        if let Some(row_group_idx) = first_row_group_opt {
            let mut reader = file_info
                .row_group_reader_builder(row_group_idx)?
                .with_limit(1)
                .build()?;
            if let Some(record_batch) = reader.next() {
                record_batch_to_ndjson_docs(&record_batch?).with_context(|| {
                    format!("unsupported Parquet schema in `{}`", file_info.file_uri)
                })?;
            }
        }
        Ok(file_info)
    }

    pub fn num_rows(&self) -> u64 {
        let file_metadata = self.arrow_metadata.metadata().file_metadata();
        file_metadata.num_rows().max(0) as u64
    }

    pub fn num_row_groups(&self) -> usize {
        self.arrow_metadata.metadata().num_row_groups()
    }

    /// Uncompressed size of the file, as reported by the footer.
    pub fn num_uncompressed_bytes(&self) -> u64 {
        self.arrow_metadata
            .metadata()
            .row_groups()
            .iter()
            .map(|row_group| row_group.total_byte_size().max(0) as u64)
            .sum()
    }

    /// Builds a [`ParquetWorkPlan`] containing only the row groups that still have rows missing
    /// from `checkpoint_opt`.
    pub fn into_work_plan(self, checkpoint_opt: Option<&SourceCheckpoint>) -> ParquetWorkPlan {
        let mut work_items = Vec::new();
        let mut num_checkpointed_rows = 0u64;
        let mut num_remaining_rows = 0u64;

        for row_group_idx in 0..self.num_row_groups() {
            let row_group_rows = self.row_group_num_rows(row_group_idx);
            let start_row = checkpoint_opt
                .map(|checkpoint| self.num_checkpointed_rows(checkpoint, row_group_idx))
                .unwrap_or(0);
            num_checkpointed_rows += start_row;
            if start_row < row_group_rows {
                num_remaining_rows += row_group_rows - start_row;
                work_items.push(RowGroupWork {
                    row_group_idx,
                    start_row,
                });
            }
        }

        ParquetWorkPlan {
            file_info: self,
            work_items,
            num_checkpointed_rows,
            num_remaining_rows,
            next_work_idx: AtomicUsize::new(0),
        }
    }

    fn row_group_reader_builder(
        &self,
        row_group_idx: usize,
    ) -> anyhow::Result<ParquetRecordBatchReaderBuilder<File>> {
        let file = File::open(&self.filepath)
            .with_context(|| format!("failed to open file `{}`", self.filepath.display()))?;
        Ok(
            ParquetRecordBatchReaderBuilder::new_with_metadata(file, self.arrow_metadata.clone())
                .with_row_groups(vec![row_group_idx])
                .with_projection(self.projection.clone())
                .with_batch_size(self.batch_num_rows),
        )
    }

    fn num_checkpointed_rows(&self, checkpoint: &SourceCheckpoint, row_group_idx: usize) -> u64 {
        let partition_id = row_group_partition_id(&self.file_uri, row_group_idx);
        let num_rows = checkpoint
            .position_for_partition(&partition_id)
            .and_then(|position| position.as_u64())
            .unwrap_or(0);
        num_rows.min(self.row_group_num_rows(row_group_idx))
    }

    fn row_group_num_rows(&self, row_group_idx: usize) -> u64 {
        let row_group = self.arrow_metadata.metadata().row_group(row_group_idx);
        row_group.num_rows().max(0) as u64
    }
}

struct RowGroupWork {
    row_group_idx: usize,
    start_row: u64,
}

/// Shared by all pipelines of a local Parquet load: holds the pre-filtered list of uncheckpointed
/// row groups and hands each one out at most once.
pub struct ParquetWorkPlan {
    file_info: ParquetFileInfo,
    work_items: Vec<RowGroupWork>,
    num_checkpointed_rows: u64,
    num_remaining_rows: u64,
    next_work_idx: AtomicUsize,
}

impl ParquetWorkPlan {
    pub fn file_uri(&self) -> &Uri {
        &self.file_info.file_uri
    }

    pub fn num_total_rows(&self) -> u64 {
        self.file_info.num_rows()
    }

    pub fn num_total_row_groups(&self) -> usize {
        self.file_info.num_row_groups()
    }

    pub fn num_uncompressed_bytes(&self) -> u64 {
        self.file_info.num_uncompressed_bytes()
    }

    pub fn num_checkpointed_rows(&self) -> u64 {
        self.num_checkpointed_rows
    }

    pub fn num_remaining_rows(&self) -> u64 {
        self.num_remaining_rows
    }

    pub fn num_remaining_row_groups(&self) -> usize {
        self.work_items.len()
    }

    /// Claims the next remaining row group and returns a reader positioned at its resume offset.
    /// Returns `None` once all remaining row groups have been claimed.
    pub(super) fn next_row_group_reader(&self) -> anyhow::Result<Option<RowGroupReader>> {
        let work_idx = self.next_work_idx.fetch_add(1, Ordering::Relaxed);
        let Some(work) = self.work_items.get(work_idx) else {
            return Ok(None);
        };
        let reader = self
            .file_info
            .row_group_reader_builder(work.row_group_idx)?
            .with_offset(work.start_row as usize)
            .build()
            .with_context(|| {
                format!(
                    "failed to read row group {} of `{}`",
                    work.row_group_idx, self.file_info.file_uri
                )
            })?;
        Ok(Some(RowGroupReader {
            row_group_idx: work.row_group_idx,
            next_row: work.start_row,
            reader,
        }))
    }
}

/// Reader for a single claimed row group.
pub(super) struct RowGroupReader {
    pub row_group_idx: usize,
    /// Zero-based index of the next row that `reader` will emit within this row group.
    pub next_row: u64,
    pub reader: ParquetRecordBatchReader,
}

/// Selects the top-level columns that are not excluded. Unknown names are rejected rather than
/// ignored, so that a typo does not silently keep a column.
fn column_projection(
    arrow_metadata: &ArrowReaderMetadata,
    excluded_columns: &[String],
) -> anyhow::Result<ProjectionMask> {
    let fields = arrow_metadata.schema().fields();
    for excluded_column in excluded_columns {
        ensure!(
            fields.iter().any(|field| field.name() == excluded_column),
            "Parquet column `{excluded_column}` does not exist, available columns: {}",
            fields
                .iter()
                .map(|field| field.name().as_str())
                .collect::<Vec<_>>()
                .join(", ")
        );
    }
    let selected_root_indices: Vec<usize> = fields
        .iter()
        .enumerate()
        .filter(|(_, field)| !excluded_columns.contains(field.name()))
        .map(|(root_idx, _)| root_idx)
        .collect();
    ensure!(
        !selected_root_indices.is_empty(),
        "all the Parquet columns are excluded"
    );
    Ok(ProjectionMask::roots(
        arrow_metadata.parquet_schema(),
        selected_root_indices,
    ))
}
