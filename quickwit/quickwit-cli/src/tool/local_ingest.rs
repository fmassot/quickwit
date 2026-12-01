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

//! Execution of `quickwit tool local-ingest` for NDJSON, stdin, and Parquet inputs.

use std::collections::HashSet;
use std::io::{IsTerminal, stdout};
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::{Duration, Instant};
use std::{env, io};

use anyhow::bail;
use colored::Colorize;
use quickwit_actors::{ActorHandle, ActorState, Universe};
use quickwit_common::runtimes::RuntimesConfig;
use quickwit_common::uri::Uri;
use quickwit_config::service::QuickwitService;
use quickwit_config::{
    CLI_SOURCE_ID, IndexerConfig, NodeConfig, SourceConfig, SourceParams, TransformConfig,
};
use quickwit_index_management::{IndexService, clear_cache_directory};
use quickwit_indexing::actors::MergePipeline;
use quickwit_indexing::docs_clustering::Fingerprinter;
use quickwit_indexing::models::IndexingStatistics;
use quickwit_indexing::source::SourceFactory;
use quickwit_indexing::{
    FinishAllMergesAndShutdownPipeline, IndexingPipeline, IndexingSplitCache,
    LocalIndexingPipelinesConfig, spawn_local_indexing_pipelines,
};
use quickwit_metastore::{IndexMetadata, IndexMetadataResponseExt};
use quickwit_proto::metastore::{IndexMetadataRequest, MetastoreService, MetastoreServiceClient};
use quickwit_storage::StorageResolver;
use thousands::Separable;
use tracing::debug;

use super::LocalIngestDocsArgs;
use super::ingest_progress::{
    ThroughputCalculator, add_indexing_statistics, display_statistics, print_final_report,
};
use crate::checklist::GREEN_COLOR;
use crate::{get_resolvers, load_node_config, run_index_checklist, start_actor_runtimes};

pub(super) fn is_parquet_uri(uri: &Uri) -> bool {
    uri.extension() == Some("parquet")
}

pub async fn local_ingest_docs_cli(args: LocalIngestDocsArgs) -> anyhow::Result<()> {
    debug!(args=?args, "local-ingest-docs");
    println!("❯ Ingesting documents locally...");

    let config = load_node_config(&args.config_uri, None).await?;
    let (storage_resolver, metastore_resolver) =
        get_resolvers(&config.storage_configs, &config.metastore_configs);
    let mut metastore = metastore_resolver.resolve(&config.metastore_uri).await?;

    let source_params = if let Some(uri) = args.input_path_opt.as_ref() {
        SourceParams::file_from_uri(uri.clone())
    } else {
        SourceParams::stdin()
    };
    let transform_config = args
        .vrl_script
        .clone()
        .map(|vrl_script| TransformConfig::new(vrl_script, None));
    let source_config = SourceConfig {
        source_id: CLI_SOURCE_ID.to_string(),
        num_pipelines: args.num_pipelines,
        enabled: true,
        source_params,
        transform_config,
        input_format: args.input_format,
    };
    run_index_checklist(
        &mut metastore,
        &storage_resolver,
        &args.index_id,
        Some(&source_config),
    )
    .await?;

    // Validate Parquet input before `--overwrite` deletes anything.
    #[cfg(feature = "parquet")]
    let parquet_file_info_opt = match args.input_path_opt.clone().filter(is_parquet_uri) {
        Some(input_uri) => {
            let excluded_columns = args.excluded_columns.clone();
            let file_info = tokio::task::spawn_blocking(move || {
                quickwit_indexing::source::parquet::ParquetFileInfo::try_new(
                    input_uri,
                    &excluded_columns,
                )
            })
            .await??;
            Some(file_info)
        }
        None => None,
    };
    #[cfg(not(feature = "parquet"))]
    if args.input_path_opt.as_ref().is_some_and(is_parquet_uri) {
        bail!("Quickwit was compiled without the `parquet` feature");
    }

    if args.overwrite {
        let mut index_service = IndexService::new(metastore.clone(), storage_resolver.clone());
        index_service.clear_index(&args.index_id).await?;
    }

    let index_metadata = metastore
        .index_metadata(IndexMetadataRequest::for_index_id(args.index_id.clone()))
        .await?
        .deserialize_index_metadata()?;

    #[cfg(feature = "parquet")]
    let (num_pipelines, custom_source_factory_opt, expected_parquet_rows_opt): (
        NonZeroUsize,
        Option<Arc<dyn SourceFactory>>,
        Option<u64>,
    ) = if let Some(file_info) = parquet_file_info_opt {
        let checkpoint_opt = index_metadata.checkpoint.source_checkpoint(CLI_SOURCE_ID);
        let work_plan = Arc::new(file_info.into_work_plan(checkpoint_opt));
        println!(
            "Parquet file: {} rows ({} already loaded), {} row groups, {} uncompressed.",
            work_plan.num_total_rows().separate_with_commas(),
            work_plan.num_checkpointed_rows().separate_with_commas(),
            work_plan.num_total_row_groups().separate_with_commas(),
            bytesize::ByteSize(work_plan.num_uncompressed_bytes()),
        );
        let num_remaining_rows = work_plan.num_remaining_rows();
        if num_remaining_rows == 0 {
            if args.clear_cache {
                println!("Clearing local cache directory...");
                clear_cache_directory(&config.data_dir_path).await?;
                println!("{} Local cache directory cleared.", "✔".color(GREEN_COLOR));
            }
            println!("{} Documents successfully indexed.", "✔".color(GREEN_COLOR));
            return Ok(());
        }
        let capped_pipelines = NonZeroUsize::new(
            args.num_pipelines
                .get()
                .min(work_plan.num_remaining_row_groups()),
        )
        .expect("remaining row groups is non-zero when remaining rows is non-zero");
        let source_factory: Arc<dyn SourceFactory> =
            Arc::new(quickwit_indexing::source::parquet::ParquetSourceFactory::new(work_plan));
        (
            capped_pipelines,
            Some(source_factory),
            Some(num_remaining_rows),
        )
    } else {
        (args.num_pipelines, None, None)
    };
    #[cfg(not(feature = "parquet"))]
    let (num_pipelines, custom_source_factory_opt, expected_parquet_rows_opt): (
        NonZeroUsize,
        Option<Arc<dyn SourceFactory>>,
        Option<u64>,
    ) = (args.num_pipelines, None, None);

    let fail_on_invalid_doc = expected_parquet_rows_opt.is_some();
    let statistics = run_local_ingest(
        &args,
        &config,
        metastore,
        storage_resolver,
        index_metadata,
        source_config,
        num_pipelines,
        custom_source_factory_opt,
        fail_on_invalid_doc,
    )
    .await?;

    if statistics.num_published_splits > 0 {
        println!(
            "Now, you can query the index with the following command:\nquickwit index search \
             --index {} --config ./config/quickwit.yaml --query \"my query\"",
            args.index_id
        );
    }

    if args.clear_cache {
        println!("Clearing local cache directory...");
        clear_cache_directory(&config.data_dir_path).await?;
        println!("{} Local cache directory cleared.", "✔".color(GREEN_COLOR));
    }

    if statistics.num_invalid_docs > 0 {
        bail!("failed to ingest all the documents");
    }
    if let Some(expected_rows) = expected_parquet_rows_opt
        && statistics.num_docs != expected_rows
    {
        bail!(
            "indexed {} documents but expected {} Parquet rows",
            statistics.num_docs.separate_with_commas(),
            expected_rows.separate_with_commas()
        );
    }
    println!("{} Documents successfully indexed.", "✔".color(GREEN_COLOR));
    Ok(())
}

/// Runs the local indexing and merge pipelines until completion, shutting down the actor universe
/// on both success and failure.
#[allow(clippy::too_many_arguments)]
async fn run_local_ingest(
    args: &LocalIngestDocsArgs,
    config: &NodeConfig,
    metastore: MetastoreServiceClient,
    storage_resolver: StorageResolver,
    index_metadata: IndexMetadata,
    source_config: SourceConfig,
    num_pipelines: NonZeroUsize,
    custom_source_factory_opt: Option<Arc<dyn SourceFactory>>,
    fail_on_invalid_doc: bool,
) -> anyhow::Result<IndexingStatistics> {
    let runtimes_config = RuntimesConfig::get();
    start_actor_runtimes(
        runtimes_config,
        &HashSet::from_iter([QuickwitService::Indexer]),
    )?;
    let universe = Universe::new();
    let load_result = run_pipelines(
        &universe,
        args,
        config,
        runtimes_config.num_threads_blocking,
        metastore,
        storage_resolver,
        index_metadata,
        source_config,
        num_pipelines,
        custom_source_factory_opt,
        fail_on_invalid_doc,
    )
    .await;
    if load_result.is_err() {
        kill_and_quit(&universe).await;
    } else {
        universe.quit().await;
    }
    load_result
}

#[allow(clippy::too_many_arguments)]
async fn run_pipelines(
    universe: &Universe,
    args: &LocalIngestDocsArgs,
    config: &NodeConfig,
    num_blocking_threads: usize,
    metastore: MetastoreServiceClient,
    storage_resolver: StorageResolver,
    index_metadata: IndexMetadata,
    source_config: SourceConfig,
    num_pipelines: NonZeroUsize,
    custom_source_factory_opt: Option<Arc<dyn SourceFactory>>,
    fail_on_invalid_doc: bool,
) -> anyhow::Result<IndexingStatistics> {
    let indexer_config = IndexerConfig::default();
    let split_cache =
        Arc::new(IndexingSplitCache::from_config(&indexer_config, &config.data_dir_path).await?);
    let fingerprinter_opt = config
        .docs_clustering_config
        .as_ref()
        .map(Fingerprinter::new);

    let pipelines = spawn_local_indexing_pipelines(
        universe,
        LocalIndexingPipelinesConfig {
            node_id: config.node_id.clone(),
            data_dir_path: config.data_dir_path.clone(),
            indexer_config,
            num_blocking_threads,
            index_metadata,
            source_config,
            num_pipelines,
            metastore,
            storage_resolver,
            split_cache,
            fingerprinter_opt,
            custom_source_factory_opt,
            fail_on_invalid_doc,
        },
    )
    .await?;

    if args.input_path_opt.is_none() && io::stdin().is_terminal() {
        let eof_shortcut = match env::consts::OS {
            "windows" => "CTRL+Z",
            _ => "CTRL+D",
        };
        println!(
            "Please, enter JSON documents one line at a time.\nEnd your input using \
             {eof_shortcut}."
        );
    }

    let statistics = monitor_indexing_pipelines(
        pipelines.indexing_pipelines,
        &pipelines.merge_pipeline,
        args.input_path_opt.is_none(),
    )
    .await?;

    pipelines
        .merge_pipeline
        .mailbox()
        .ask(FinishAllMergesAndShutdownPipeline)
        .await?;
    let (merge_exit_status, _) = pipelines.merge_pipeline.join().await;
    if !merge_exit_status.is_success() {
        return Err(anyhow::Error::new(merge_exit_status).context("merge pipeline failed"));
    }
    Ok(statistics)
}

/// Kills all actors in `universe` and waits until every actor (including any registered while
/// shutting down) has exited.
async fn kill_and_quit(universe: &Universe) {
    universe.kill();
    let mut joined = HashSet::new();
    loop {
        let snapshot: HashSet<String> = universe.quit().await.into_keys().collect();
        if snapshot == joined {
            return;
        }
        joined = snapshot;
    }
}

/// Displays aggregated statistics of the indexing pipelines every second until all exit or any
/// pipeline (indexing or merge) fails.
async fn monitor_indexing_pipelines(
    mut pipeline_handles: Vec<ActorHandle<IndexingPipeline>>,
    merge_pipeline_handle: &ActorHandle<MergePipeline>,
    is_stdin: bool,
) -> anyhow::Result<IndexingStatistics> {
    let mut stdout_handle = stdout();
    let start_time = Instant::now();
    let mut throughput_calculator = ThroughputCalculator::new(start_time);
    let mut report_interval = tokio::time::interval(Duration::from_secs(1));

    let mut failed_pipeline_idx_opt = None;
    loop {
        report_interval.tick().await;
        if merge_pipeline_handle.state() == ActorState::Failure {
            bail!("merge pipeline failed during ingestion");
        }
        let mut observation = IndexingStatistics::default();
        let mut all_exited = true;
        for (idx, pipeline_handle) in pipeline_handles.iter().enumerate() {
            pipeline_handle.refresh_observe();
            let pipeline_observation = pipeline_handle.last_observation();
            add_indexing_statistics(&mut observation, &pipeline_observation);
            let state = pipeline_handle.state();
            if state == ActorState::Failure {
                failed_pipeline_idx_opt = Some(idx);
                break;
            }
            all_exited &= state.is_exit();
        }
        if failed_pipeline_idx_opt.is_some() {
            break;
        }

        // Let's not display live statistics to allow screen to scroll.
        if observation.num_docs > 0 {
            display_statistics(&mut stdout_handle, &mut throughput_calculator, &observation)?;
        }

        if all_exited {
            break;
        }
    }

    // If a pipeline failed while others are still running, extract its root error immediately
    // without blocking on the remaining pipelines.
    if let Some(failed_idx) = failed_pipeline_idx_opt {
        let failed_handle = pipeline_handles.swap_remove(failed_idx);
        let (pipeline_exit_status, _) = failed_handle.join().await;
        return Err(anyhow::Error::new(pipeline_exit_status).context("indexing pipeline failed"));
    }

    let mut pipeline_statistics = IndexingStatistics::default();
    for pipeline_handle in pipeline_handles {
        let (pipeline_exit_status, statistics) = pipeline_handle.join().await;
        if !pipeline_exit_status.is_success() {
            return Err(
                anyhow::Error::new(pipeline_exit_status).context("indexing pipeline failed")
            );
        }
        add_indexing_statistics(&mut pipeline_statistics, &statistics);
    }

    if pipeline_statistics.num_docs == 0 {
        return Ok(pipeline_statistics);
    }

    if is_stdin {
        display_statistics(
            &mut stdout_handle,
            &mut throughput_calculator,
            &pipeline_statistics,
        )?;
    }
    print_final_report(&pipeline_statistics, start_time.elapsed());

    Ok(pipeline_statistics)
}
