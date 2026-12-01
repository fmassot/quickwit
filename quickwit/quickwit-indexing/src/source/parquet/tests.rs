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

use std::fs::File;
use std::num::NonZeroUsize;
use std::str::FromStr;
use std::sync::Arc;

use anyhow::Context;
use arrow_array::types::{Float16Type, Float64Type, Int32Type};
use arrow_array::{
    ArrayRef, ArrowPrimitiveType, BinaryArray, BinaryViewArray, BooleanArray, DictionaryArray,
    FixedSizeBinaryArray, FixedSizeListArray, Float16Array, Float32Array, Float64Array, Int32Array,
    Int64Array, LargeBinaryArray, ListArray, RecordBatch, StringArray, StructArray,
    TimestampMillisecondArray,
};
use arrow_schema::Field;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::basic::{BrotliLevel, Compression, GzipLevel, ZstdLevel};
use quickwit_actors::{Command, Universe};
use quickwit_common::uri::Uri;
use quickwit_config::{FileSourceParams, SourceConfig, SourceInputFormat, SourceParams};
use quickwit_metastore::checkpoint::{SourceCheckpoint, SourceCheckpointDelta};
use quickwit_proto::types::{IndexUid, Position};
use serde_json::{Value as JsonValue, json};

use super::json_encoder::record_batch_to_ndjson_docs;
use super::testsuite::write_record_batch_as_parquet_file;
use super::{
    ParquetFileInfo, ParquetSourceFactory, row_group_partition_id, write_json_docs_as_parquet_file,
};
use crate::models::RawDocBatch;
use crate::source::tests::SourceRuntimeBuilder;
use crate::source::{SourceActor, SourceFactory};

fn source_config(file_uri: &Uri, input_format: SourceInputFormat) -> SourceConfig {
    SourceConfig {
        source_id: "test-parquet-source".to_string(),
        num_pipelines: NonZeroUsize::MIN,
        enabled: true,
        source_params: SourceParams::File(FileSourceParams::Filepath(file_uri.clone())),
        transform_config: None,
        input_format,
    }
}

/// Writes rows `{"id": i}` in row groups of `row_group_num_rows` rows.
fn write_ids(dir: &std::path::Path, num_rows: usize, row_group_num_rows: usize) -> Uri {
    let path = dir.join("ids.parquet");
    let json_docs: Vec<JsonValue> = (0..num_rows).map(|id| json!({"id": id})).collect();
    write_json_docs_as_parquet_file(&path, &json_docs, row_group_num_rows).unwrap();
    Uri::from_str(path.to_str().unwrap()).unwrap()
}

/// Runs a source in batches of 3 rows from `initial_checkpoint_delta` and returns the emitted
/// batches and the resulting checkpoint.
async fn run_source(
    file_uri: &Uri,
    initial_checkpoint_delta: SourceCheckpointDelta,
) -> (Vec<RawDocBatch>, SourceCheckpoint) {
    let mut initial_checkpoint = SourceCheckpoint::default();
    initial_checkpoint
        .try_apply_delta(initial_checkpoint_delta)
        .unwrap();
    let work_plan = Arc::new(
        ParquetFileInfo::try_new_with_batch_num_rows(file_uri.clone(), &[], 3)
            .unwrap()
            .into_work_plan(Some(&initial_checkpoint)),
    );
    let source_runtime = SourceRuntimeBuilder::new(
        IndexUid::new_with_random_ulid("test-index"),
        source_config(file_uri, SourceInputFormat::Json),
    )
    .with_mock_metastore(None)
    .build();
    let source = ParquetSourceFactory::new(work_plan)
        .create_source(source_runtime)
        .await
        .unwrap();
    let universe = Universe::with_accelerated_time();
    let (mailbox, inbox) = universe.create_test_mailbox::<crate::actors::DocProcessor>();
    let (_, handle) = universe
        .spawn_builder()
        .spawn(SourceActor::new(source, mailbox));
    assert!(handle.join().await.0.is_success());
    universe.assert_quit().await;

    let mut messages = inbox.drain_for_test();
    let last_message = messages.pop().unwrap();
    assert!(matches!(
        last_message.downcast_ref::<Command>(),
        Some(Command::ExitWithSuccess)
    ));
    let batches: Vec<RawDocBatch> = messages
        .into_iter()
        .map(|message| *message.downcast::<RawDocBatch>().unwrap())
        .collect();
    let mut checkpoint = initial_checkpoint;
    for batch in &batches {
        checkpoint
            .try_apply_delta(batch.checkpoint_delta.clone())
            .unwrap();
    }
    (batches, checkpoint)
}

fn ids(batches: &[RawDocBatch]) -> Vec<u64> {
    let docs = batches.iter().flat_map(|batch| batch.docs.iter());
    docs.map(|doc| {
        serde_json::from_slice::<JsonValue>(doc).unwrap()["id"]
            .as_u64()
            .unwrap()
    })
    .collect()
}

fn row_group_position(checkpoint: &SourceCheckpoint, file_uri: &Uri, idx: usize) -> u64 {
    let partition_id = row_group_partition_id(file_uri, idx);
    let position = checkpoint.position_for_partition(&partition_id).unwrap();
    position.as_u64().unwrap()
}

#[tokio::test]
async fn test_parquet_source() {
    let temp_dir = tempfile::tempdir().unwrap();
    // Row groups of 4, 4 and 2 rows, read in batches of 3 rows.
    let file_uri = write_ids(temp_dir.path(), 10, 4);
    let (batches, checkpoint) = run_source(&file_uri, SourceCheckpointDelta::default()).await;
    let batch_sizes: Vec<usize> = batches.iter().map(|batch| batch.docs.len()).collect();
    assert_eq!(batch_sizes, [3, 1, 3, 1, 2]);
    assert_eq!(ids(&batches), (0..10).collect::<Vec<u64>>());
    for (row_group_idx, num_rows) in [(0, 4), (1, 4), (2, 2)] {
        let position = row_group_position(&checkpoint, &file_uri, row_group_idx);
        assert_eq!(position, num_rows);
    }
}

#[tokio::test]
async fn test_parquet_source_resumes_from_checkpoint() {
    let temp_dir = tempfile::tempdir().unwrap();
    let file_uri = write_ids(temp_dir.path(), 10, 4);
    // Row group 0 was fully read, row group 1 up to its third row, row group 2 not at all.
    let mut checkpoint_delta = SourceCheckpointDelta::default();
    for (row_group_idx, num_rows) in [(0, 4u64), (1, 3)] {
        let partition_id = row_group_partition_id(&file_uri, row_group_idx);
        let to_position = Position::offset(num_rows);
        checkpoint_delta
            .record_partition_delta(partition_id, Position::Beginning, to_position)
            .unwrap();
    }
    let (batches, checkpoint) = run_source(&file_uri, checkpoint_delta).await;
    assert_eq!(ids(&batches), [7, 8, 9]);
    assert_eq!(row_group_position(&checkpoint, &file_uri, 1), 4);
    assert_eq!(row_group_position(&checkpoint, &file_uri, 2), 2);

    let work_plan = ParquetFileInfo::try_new(file_uri, &[])
        .unwrap()
        .into_work_plan(Some(&checkpoint));
    assert_eq!(work_plan.num_checkpointed_rows(), 10);
    assert_eq!(work_plan.num_remaining_rows(), 0);
    assert_eq!(work_plan.num_remaining_row_groups(), 0);
}

#[test]
fn test_parquet_excluded_columns_are_not_read() {
    let temp_dir = tempfile::tempdir().unwrap();
    let path = temp_dir.path().join("columns.parquet");
    let json_docs = [json!({"id": 1, "message": "hello", "extra": {"nested": 2}})];
    write_json_docs_as_parquet_file(&path, &json_docs, 10).unwrap();
    let file_uri = Uri::from_str(path.to_str().unwrap()).unwrap();

    let excluded_columns = ["extra".to_string(), "message".to_string()];
    let work_plan = ParquetFileInfo::try_new(file_uri.clone(), &excluded_columns)
        .unwrap()
        .into_work_plan(None);
    let mut current = work_plan.next_row_group_reader().unwrap().unwrap();
    let record_batch = current.reader.next().unwrap().unwrap();
    assert_eq!(to_json_docs(&record_batch), [json!({"id": 1})]);

    for (excluded_columns, expected_error) in [
        (vec!["unknown".to_string()], "does not exist"),
        (
            vec!["id".to_string(), "message".to_string(), "extra".to_string()],
            "all the Parquet columns are excluded",
        ),
    ] {
        let error = ParquetFileInfo::try_new(file_uri.clone(), &excluded_columns)
            .err()
            .unwrap();
        assert!(error.to_string().contains(expected_error), "{error:#}");
    }
}

#[tokio::test]
async fn test_parquet_source_rejects_other_inputs() {
    let temp_dir = tempfile::tempdir().unwrap();
    let file_uri = write_ids(temp_dir.path(), 3, 2);
    let other_file_uri = Uri::from_str("/other.parquet").unwrap();
    for (source_file_uri, input_format) in [
        (&other_file_uri, SourceInputFormat::Json),
        (&file_uri, SourceInputFormat::PlainText),
    ] {
        let work_plan = Arc::new(
            ParquetFileInfo::try_new(file_uri.clone(), &[])
                .unwrap()
                .into_work_plan(None),
        );
        let source_runtime = SourceRuntimeBuilder::new(
            IndexUid::new_with_random_ulid("test-index"),
            source_config(source_file_uri, input_format),
        )
        .with_mock_metastore(None)
        .build();
        let error = ParquetSourceFactory::new(work_plan)
            .create_source(source_runtime)
            .await
            .err()
            .unwrap();
        assert!(error.to_string().contains("must read"), "{error:#}");
    }
    let error = ParquetFileInfo::try_new(Uri::for_test("s3://bucket/test.parquet"), &[])
        .err()
        .unwrap();
    assert!(error.to_string().contains("only supports local files"));
}

#[test]
fn test_parquet_supports_standard_compression_codecs() {
    let temp_dir = tempfile::tempdir().unwrap();
    let batch = RecordBatch::try_from_iter([
        ("id", Arc::new(Int64Array::from(vec![1, 2, 3])) as ArrayRef),
        (
            "message",
            Arc::new(StringArray::from(vec!["alpha", "beta", "gamma"])),
        ),
    ])
    .unwrap();
    let codecs = [
        ("uncompressed", Compression::UNCOMPRESSED),
        ("snappy", Compression::SNAPPY),
        ("gzip", Compression::GZIP(GzipLevel::default())),
        ("brotli", Compression::BROTLI(BrotliLevel::default())),
        ("lz4_raw", Compression::LZ4_RAW),
        ("zstd", Compression::ZSTD(ZstdLevel::default())),
    ];
    for (name, codec) in codecs {
        let path = temp_dir.path().join(format!("{name}.parquet"));
        write_record_batch_as_parquet_file(&path, &batch, 2, codec).unwrap();
        let uri = Uri::from_str(path.to_str().unwrap()).unwrap();
        let work_plan = ParquetFileInfo::try_new(uri, &[])
            .with_context(|| format!("codec `{name}` should be supported"))
            .unwrap()
            .into_work_plan(None);
        assert_eq!(work_plan.num_remaining_rows(), 3);
        let mut reader = work_plan.next_row_group_reader().unwrap().unwrap();
        let decoded = reader.reader.next().unwrap().unwrap();
        assert_eq!(
            to_json_docs(&decoded),
            [
                json!({"id": 1, "message": "alpha"}),
                json!({"id": 2, "message": "beta"}),
            ]
        );
    }
}

fn one_column_batch(array: ArrayRef) -> RecordBatch {
    RecordBatch::try_from_iter([("value", array)]).unwrap()
}

fn to_json_docs(record_batch: &RecordBatch) -> Vec<JsonValue> {
    let docs = record_batch_to_ndjson_docs(record_batch).unwrap();
    docs.iter()
        .map(|doc| serde_json::from_slice(doc).unwrap())
        .collect()
}

fn nested(array: ArrayRef, nulls: Option<Vec<bool>>) -> ArrayRef {
    let field = Arc::new(Field::new("inner", array.data_type().clone(), true));
    let nulls = nulls.map(Into::into);
    Arc::new(StructArray::new(vec![field].into(), vec![array], nulls))
}

fn dictionary(keys: Vec<Option<i32>>, values: ArrayRef) -> ArrayRef {
    let keys = Int32Array::from(keys);
    Arc::new(DictionaryArray::<Int32Type>::try_new(keys, values).unwrap())
}

#[test]
fn test_record_batch_to_ndjson_docs() {
    let flags = Arc::new(BooleanArray::from(vec![Some(true), None])) as ArrayRef;
    let record_batch = RecordBatch::try_from_iter([
        ("id", Arc::new(Int64Array::from(vec![1, 2])) as ArrayRef),
        (
            "message",
            Arc::new(StringArray::from(vec![Some("hello\nworld"), None])),
        ),
        (
            "ts",
            Arc::new(TimestampMillisecondArray::from(vec![Some(1_000), None])),
        ),
        (
            "ts_utc",
            Arc::new(TimestampMillisecondArray::from(vec![Some(1_000), None]).with_timezone("UTC")),
        ),
        ("nested", nested(flags, None)),
    ])
    .unwrap();
    assert_eq!(
        to_json_docs(&record_batch),
        [
            json!({
                "id": 1,
                "message": "hello\nworld",
                "ts": "1970-01-01T00:00:01Z",
                "ts_utc": "1970-01-01T00:00:01Z",
                "nested": {"inner": true},
            }),
            json!({"id": 2, "nested": {}}),
        ]
    );
}

#[test]
fn test_parquet_binary_values_are_base64() {
    let values = vec![Some(&[1, 2][..]), None];
    let arrays: Vec<ArrayRef> = vec![
        Arc::new(BinaryArray::from(values.clone())),
        Arc::new(LargeBinaryArray::from(values.clone())),
        Arc::new(BinaryViewArray::from(values.clone())),
        Arc::new(
            FixedSizeBinaryArray::try_from_sparse_iter_with_size(values.into_iter(), 2).unwrap(),
        ),
        dictionary(
            vec![Some(0), None],
            Arc::new(BinaryArray::from(vec![&[1, 2][..]])),
        ),
    ];
    for array in arrays {
        let docs = to_json_docs(&one_column_batch(array));
        assert_eq!(docs, [json!({"value": "AQI="}), json!({})]);
    }
    // Parquet may decode binary columns with another Arrow type.
    let temp_dir = tempfile::tempdir().unwrap();
    let path = temp_dir.path().join("binary.parquet");
    let binary = Arc::new(BinaryArray::from(vec![&[1, 2][..]])) as ArrayRef;
    write_record_batch_as_parquet_file(
        &path,
        &one_column_batch(binary.clone()),
        3,
        Compression::UNCOMPRESSED,
    )
    .unwrap();
    let mut reader = ParquetRecordBatchReaderBuilder::try_new(File::open(&path).unwrap())
        .unwrap()
        .build()
        .unwrap();
    let decoded_batch = reader.next().unwrap().unwrap();
    assert_eq!(to_json_docs(&decoded_batch), [json!({"value": "AQI="})]);
    // Nested in a dictionary, including empty values.
    let item_field = Arc::new(Field::new("item", binary.data_type().clone(), false));
    let empty = Arc::new(BinaryArray::from(vec![&[1, 2][..], &[][..]])) as ArrayRef;
    let list = Arc::new(FixedSizeListArray::try_new(item_field, 2, empty, None).unwrap());
    let docs = to_json_docs(&one_column_batch(nested(
        dictionary(vec![Some(0)], list),
        None,
    )));
    assert_eq!(docs, [json!({"value": {"inner": ["AQI=", ""]}})]);
}

#[test]
fn test_parquet_rejects_nonfinite_floats() {
    for value in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
        let float16 = <Float16Type as ArrowPrimitiveType>::Native::from_f64(value);
        let arrays: Vec<ArrayRef> = vec![
            Arc::new(Float16Array::from(vec![Some(float16), None])),
            Arc::new(Float32Array::from(vec![Some(value as f32), None])),
            Arc::new(Float64Array::from(vec![Some(value), None])),
        ];
        for array in arrays {
            let dictionary = dictionary(vec![Some(0), Some(1)], array.clone());
            for candidate in [array, dictionary.clone(), nested(dictionary, None)] {
                let record_batch = one_column_batch(candidate);
                let error = record_batch_to_ndjson_docs(&record_batch).unwrap_err();
                assert!(
                    format!("{error:#}").contains("non-finite float"),
                    "{error:#}"
                );
            }
        }
        let list = Arc::new(ListArray::from_iter_primitive::<Float64Type, _, _>([Some(
            vec![Some(1.0), Some(value)],
        )])) as ArrayRef;
        let error = record_batch_to_ndjson_docs(&one_column_batch(nested(list, None)));
        assert!(format!("{:#}", error.unwrap_err()).contains("non-finite float"));
    }
}

#[test]
fn test_parquet_masked_nonfinite_floats_are_supported() {
    for value in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
        let floats = Arc::new(Float64Array::from(vec![value, 1.5])) as ArrayRef;
        // Masked by a null parent.
        let parent = nested(floats.clone(), Some(vec![false, true]));
        let expected = [json!({}), json!({"value": {"inner": 1.5}})];
        assert_eq!(to_json_docs(&one_column_batch(parent.clone())), expected);
        // Null value.
        let nullable = Arc::new(Float64Array::new(
            vec![value, 1.5].into(),
            Some(vec![false, true].into()),
        )) as ArrayRef;
        let expected = [json!({}), json!({"value": 1.5})];
        assert_eq!(to_json_docs(&one_column_batch(nullable)), expected);
        // Unused dictionary value, and null key.
        let unused = dictionary(vec![Some(1), None], floats);
        let expected = [json!({"value": 1.5}), json!({})];
        assert_eq!(to_json_docs(&one_column_batch(unused)), expected);
        // Valid key referencing a null value.
        let null_value = dictionary(vec![Some(0), Some(1)], parent);
        let expected = [json!({}), json!({"value": {"inner": 1.5}})];
        assert_eq!(to_json_docs(&one_column_batch(null_value)), expected);
    }
}
