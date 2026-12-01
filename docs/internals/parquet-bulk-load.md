# Parquet bulk load (CLI only)

Index a local Parquet file in parallel with multiple indexing pipelines:

```bash
quickwit tool local-ingest --index idx --input-path file:///data/x.parquet --num-pipelines N
```

Requires the `parquet` Cargo feature (disabled by default). No cluster config
or protobuf changes.

## Architecture

`local-ingest` spawns `IndexingPipeline`s and a shared `MergePipeline` directly
in a local actor `Universe` via `spawn_local_indexing_pipelines`, without
spinning up an `IndexingService` or a fake gossip cluster:

```
CLI (local_ingest_docs_cli)
 ├─ ParquetFileInfo::try_new(file, excluded_columns)  // validates footer, projection, first row
 ├─ optional --overwrite clears index (only after validation succeeds)
 ├─ ParquetWorkPlan = file_info.into_work_plan(checkpoint)  // pre-filters remaining row groups
 ├─ spawn_local_indexing_pipelines:
 │   ├─ MergePipeline (fail-fast)
 │   └─ IndexingPipeline × min(N, remaining_row_groups) (fail-fast, fail-on-invalid-doc)
 │       └─ custom SourceFactory: ParquetSourceFactory { work_plan }
 │           └─ ParquetSource claims row groups, decodes on Quickwit's CPU thread pool,
 │              emits NDJSON RawDocBatch to DocProcessor
 └─ FinishAllMergesAndShutdownPipeline  // waits deterministically for cascading merges to settle
```

Key design properties:

- **No `SourceLoader` or `IndexingService` overrides**: `ParquetSourceFactory`
  is passed directly to `IndexingPipeline::with_source_factory`, so servers
  (`quickwit_supported_sources`) never expose Parquet ingestion.
- **Dedicated CPU pool**: Parquet decompression, Arrow decoding, and JSON
  encoding run via `quickwit_common::thread_pool::run_cpu_intensive` instead of
  occupying Tokio's blocking runtime needed by `DocProcessor` and `Indexer`.
- **Supported codecs**: uncompressed, Snappy, GZIP, Brotli, LZ4, and Zstd.
- **Column pruning**: `--exclude-columns` drops top-level columns at read time
  via Arrow's `ProjectionMask`. Unknown column names are rejected upfront.

## Checkpointing and failure handling

- Each row group has its own checkpoint partition (`<file_uri>#row-group-<i>`),
  positioned at its number of rows loaded.
- `ParquetWorkPlan` filters out already-checkpointed row groups once before
  spawning pipelines; re-running on an already-loaded file exits immediately
  without spawning pipelines, and pipeline count is capped to remaining row
  groups.
- Pipelines run with `fail_fast` and `fail_on_invalid_doc`: the first invalid
  document or decode error aborts `DocProcessor`/`ParquetSource` before
  forwarding that batch's checkpoint delta downstream, terminating the load
  immediately with the root error and never checkpointing an invalid row as
  loaded.
- Once all indexing pipelines finish, `FinishAllMergesAndShutdownPipeline`
  keeps `MergePublisher → MergePlanner` connected until `MergePlanner` confirms
  no merges remain in flight and no further merge operations are produced, then
  disconnects and runs finalization.

## Benchmark settings

Splits are merged according to the index merge policy. Size splits with
`split_num_docs_target`; use `no_merge` to keep them unchanged.
`--num-pipelines` defaults to half the CPUs: 16 pipelines was the fastest on an
m8gd.8xlarge (32 vCPUs) with 5M-document splits.
