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

//! Parallel local Parquet source for `quickwit tool local-ingest`.
//! See `docs/internals/parquet-bulk-load.md`.
//!
//! All pipelines of a load share one [`ParquetWorkPlan`]: each pipeline pulls uncheckpointed row
//! groups on demand, decodes and JSON-encodes them on Quickwit's CPU thread pool, and emits
//! `RawDocBatch`es with per-row-group checkpoints.

mod json_encoder;
mod reader;
#[cfg(test)]
mod tests;
#[cfg(any(test, feature = "testsuite"))]
mod testsuite;

use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, ensure};
use async_trait::async_trait;
use bytes::Bytes;
use quickwit_actors::{ActorExitStatus, Mailbox};
use quickwit_common::thread_pool::run_cpu_intensive;
use quickwit_config::{FileSourceParams, SourceInputFormat, SourceParams};
use quickwit_proto::metastore::SourceType;
use quickwit_proto::types::Position;
use serde_json::json;

use self::json_encoder::record_batch_to_ndjson_docs;
use self::reader::RowGroupReader;
pub use self::reader::{ParquetFileInfo, ParquetWorkPlan, row_group_partition_id};
#[cfg(any(test, feature = "testsuite"))]
pub use self::testsuite::{write_f64_values_as_parquet_file, write_json_docs_as_parquet_file};
use crate::actors::DocProcessor;
use crate::source::{
    BATCH_NUM_BYTES_LIMIT, BatchBuilder, Source, SourceContext, SourceFactory, SourceRuntime,
};

/// Creates [`ParquetSource`] instances sharing one [`ParquetWorkPlan`].
///
/// Passed directly to
/// [`IndexingPipeline::with_source_factory`](crate::IndexingPipeline::with_source_factory)
/// by `quickwit tool local-ingest` so server-side
/// [`quickwit_supported_sources`](crate::source::quickwit_supported_sources) never exposes Parquet
/// ingestion.
pub struct ParquetSourceFactory {
    work_plan: Arc<ParquetWorkPlan>,
}

impl ParquetSourceFactory {
    pub fn new(work_plan: Arc<ParquetWorkPlan>) -> Self {
        Self { work_plan }
    }
}

#[async_trait]
impl SourceFactory for ParquetSourceFactory {
    async fn create_source(
        &self,
        source_runtime: SourceRuntime,
    ) -> anyhow::Result<Box<dyn Source>> {
        let source_config = &source_runtime.source_config;
        let reads_plan_file = matches!(
            &source_config.source_params,
            SourceParams::File(FileSourceParams::Filepath(file_uri))
                if file_uri == self.work_plan.file_uri()
        );
        ensure!(
            reads_plan_file && source_config.input_format == SourceInputFormat::Json,
            "the Parquet source must read `{}` as `json` documents",
            self.work_plan.file_uri()
        );
        Ok(Box::new(ParquetSource {
            work_plan: self.work_plan.clone(),
            current_opt: None,
            num_rows_emitted: 0,
        }))
    }
}

/// Emits row groups claimed from a shared [`ParquetWorkPlan`] as JSON documents.
pub struct ParquetSource {
    work_plan: Arc<ParquetWorkPlan>,
    /// Active row group reader, temporarily moved into the CPU pool while decoding a batch.
    current_opt: Option<RowGroupReader>,
    num_rows_emitted: u64,
}

#[async_trait]
impl Source for ParquetSource {
    async fn emit_batches(
        &mut self,
        doc_processor_mailbox: &Mailbox<DocProcessor>,
        ctx: &SourceContext,
    ) -> Result<Duration, ActorExitStatus> {
        let next_batch = ctx
            .protect_future(decode_next_batch(
                self.work_plan.clone(),
                self.current_opt.take(),
            ))
            .await?;
        let Some((mut current, docs)) = next_batch else {
            ctx.send_exit_with_success(doc_processor_mailbox).await?;
            return Err(ActorExitStatus::Success);
        };
        let partition_id = row_group_partition_id(self.work_plan.file_uri(), current.row_group_idx);

        // Split between documents; a single document may exceed `BATCH_NUM_BYTES_LIMIT`.
        let mut batch_builder = BatchBuilder::new(SourceType::File);
        let num_docs = docs.len();
        for (doc_idx, doc) in docs.into_iter().enumerate() {
            batch_builder.add_doc(doc);
            let is_last_doc = doc_idx + 1 == num_docs;
            if !is_last_doc && batch_builder.num_bytes < BATCH_NUM_BYTES_LIMIT {
                continue;
            }
            let num_batch_rows = batch_builder.docs.len() as u64;
            let from_position = Position::offset(current.next_row);
            current.next_row += num_batch_rows;
            batch_builder
                .checkpoint_delta
                .record_partition_delta(
                    partition_id.clone(),
                    from_position,
                    Position::offset(current.next_row),
                )
                .context("failed to record the Parquet checkpoint")?;
            self.num_rows_emitted += num_batch_rows;
            let raw_doc_batch =
                std::mem::replace(&mut batch_builder, BatchBuilder::new(SourceType::File)).build();
            ctx.send_message(doc_processor_mailbox, raw_doc_batch)
                .await?;
        }
        self.current_opt = Some(current);
        Ok(Duration::ZERO)
    }

    fn name(&self) -> String {
        format!(
            "ParquetSource {{ file_uri: {} }}",
            self.work_plan.file_uri()
        )
    }

    fn observable_state(&self) -> serde_json::Value {
        json!({ "num_rows_emitted": self.num_rows_emitted })
    }
}

/// Decodes and JSON-encodes the next batch on Quickwit's CPU thread pool, keeping Tokio's blocking
/// runtime free for `DocProcessor` and `Indexer`. Advances past exhausted row groups; `None`
/// marks EOF.
async fn decode_next_batch(
    work_plan: Arc<ParquetWorkPlan>,
    mut current_opt: Option<RowGroupReader>,
) -> anyhow::Result<Option<(RowGroupReader, Vec<Bytes>)>> {
    run_cpu_intensive(move || {
        loop {
            let current = match current_opt.take() {
                Some(current) => Some(current),
                None => work_plan.next_row_group_reader()?,
            };
            let Some(mut current) = current else {
                return Ok(None);
            };
            let docs_res = match current.reader.next() {
                Some(Ok(record_batch)) => record_batch_to_ndjson_docs(&record_batch),
                Some(Err(error)) => Err(anyhow::Error::from(error)),
                None => continue,
            };
            let docs = docs_res.with_context(|| {
                format!(
                    "failed to decode row group {} of `{}`",
                    current.row_group_idx,
                    work_plan.file_uri()
                )
            })?;
            return Ok(Some((current, docs)));
        }
    })
    .await
    .context("Parquet decoding task panicked")?
}
