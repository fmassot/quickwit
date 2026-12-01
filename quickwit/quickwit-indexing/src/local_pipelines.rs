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

//! Spawns one-shot local indexing and merge pipelines directly in a [`Universe`] without an
//! [`IndexingService`](crate::IndexingService) or gossip cluster.

use std::num::NonZeroUsize;
use std::path::PathBuf;
use std::sync::Arc;

use anyhow::Context;
use quickwit_actors::{ActorHandle, Universe};
use quickwit_common::pubsub::EventBroker;
use quickwit_common::{io, temp_dir};
use quickwit_config::{
    IndexerConfig, SourceConfig, build_doc_mapper, indexing_pipeline_params_fingerprint,
};
use quickwit_ingest::{IngesterPool, QUEUES_DIR_NAME};
use quickwit_metastore::IndexMetadata;
use quickwit_proto::indexing::{IndexingPipelineId, MergePipelineId};
use quickwit_proto::metastore::MetastoreServiceClient;
use quickwit_proto::types::{NodeId, PipelineUid};
use quickwit_storage::StorageResolver;
use tokio::sync::Semaphore;

use crate::actors::{
    INDEXING_DIR_NAME, INDEXING_IO_THROUGHPUT_LIMITER, MergePipeline, MergePipelineParams,
    MergeSchedulerService,
};
use crate::docs_clustering::Fingerprinter;
use crate::merge_policy::merge_policy_from_settings;
use crate::source::SourceFactory;
use crate::{IndexingPipeline, IndexingPipelineParams, IndexingSplitCache, IndexingSplitStore};

/// Configuration for [`spawn_local_indexing_pipelines`].
pub struct LocalIndexingPipelinesConfig {
    pub node_id: NodeId,
    pub data_dir_path: PathBuf,
    pub indexer_config: IndexerConfig,
    pub num_blocking_threads: usize,
    pub index_metadata: IndexMetadata,
    pub source_config: SourceConfig,
    pub num_pipelines: NonZeroUsize,
    pub metastore: MetastoreServiceClient,
    pub storage_resolver: StorageResolver,
    pub split_cache: Arc<IndexingSplitCache>,
    pub fingerprinter_opt: Option<Fingerprinter>,
    /// Optional custom source factory (e.g. local Parquet bulk load). When `None`, pipelines use
    /// [`quickwit_supported_sources`](crate::source::quickwit_supported_sources).
    pub custom_source_factory_opt: Option<Arc<dyn SourceFactory>>,
    /// When true, pipelines fail immediately on the first invalid document instead of skipping it
    /// and advancing the checkpoint.
    pub fail_on_invalid_doc: bool,
}

/// Handles to the pipelines spawned by [`spawn_local_indexing_pipelines`].
pub struct LocalIndexingPipelines {
    pub indexing_pipelines: Vec<ActorHandle<IndexingPipeline>>,
    pub merge_pipeline: ActorHandle<MergePipeline>,
}

/// Spawns `config.num_pipelines` indexing pipelines sharing one merge pipeline in `universe`.
///
/// Both indexing and merge pipelines run in fail-fast mode so any failure exits immediately with
/// the underlying actor error instead of scheduling retries.
pub async fn spawn_local_indexing_pipelines(
    universe: &Universe,
    config: LocalIndexingPipelinesConfig,
) -> anyhow::Result<LocalIndexingPipelines> {
    let LocalIndexingPipelinesConfig {
        node_id,
        data_dir_path,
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
    } = config;

    let index_uid = index_metadata.index_uid.clone();
    let index_config = index_metadata.into_index_config();
    let storage = storage_resolver
        .resolve(&index_config.index_uri)
        .await
        .context("failed to resolve index storage")?;
    let doc_mapper = build_doc_mapper(&index_config.doc_mapping, &index_config.search_settings)?;
    let merge_policy = merge_policy_from_settings(&index_config.indexing_settings);
    let retention_policy = index_config.retention_policy_opt.clone();
    let split_store = IndexingSplitStore::new(storage.clone(), split_cache);
    let params_fingerprint = indexing_pipeline_params_fingerprint(&index_config, &source_config);

    let indexing_root_directory =
        temp_dir::create_or_purge_directory(&data_dir_path.join(INDEXING_DIR_NAME)).await?;
    let queues_dir_path = data_dir_path.join(QUEUES_DIR_NAME);
    let indexing_io_throughput_limiter_opt = (*INDEXING_IO_THROUGHPUT_LIMITER).clone();
    let merge_io_throughput_limiter_opt =
        indexer_config.max_merge_write_throughput.map(io::limiter);
    let cooperative_indexing_permits = if indexer_config.enable_cooperative_indexing {
        Some(Arc::new(Semaphore::new(num_blocking_threads)))
    } else {
        None
    };

    let max_concurrent_split_uploads_index =
        (indexer_config.max_concurrent_split_uploads / 2).max(1);
    let max_concurrent_split_uploads_merge =
        (indexer_config.max_concurrent_split_uploads - max_concurrent_split_uploads_index).max(1);
    let event_broker = EventBroker::default();
    let merge_scheduler_service: quickwit_actors::Mailbox<MergeSchedulerService> =
        universe.get_or_spawn_one();

    let merge_pipeline_id = MergePipelineId {
        index_uid: index_uid.clone(),
        source_id: source_config.source_id.clone(),
        node_id: node_id.clone(),
    };
    let merge_directory = temp_dir::Builder::default()
        .join(&index_uid.index_id)
        .join(&index_uid.incarnation_id.to_string())
        .join(&source_config.source_id)
        .join("merge")
        .tempdir_in(&indexing_root_directory)
        .context("failed to create merge pipeline directory")?;
    let merge_pipeline_params = MergePipelineParams {
        pipeline_id: merge_pipeline_id,
        doc_mapper: doc_mapper.clone(),
        indexing_directory: merge_directory,
        metastore: metastore.clone(),
        merge_scheduler_service,
        split_store: split_store.clone(),
        merge_policy: merge_policy.clone(),
        retention_policy: retention_policy.clone(),
        max_concurrent_split_uploads: indexer_config.max_concurrent_split_uploads,
        merge_io_throughput_limiter_opt,
        event_broker: event_broker.clone(),
    };
    let merge_pipeline =
        MergePipeline::new(merge_pipeline_params, None, universe.spawn_ctx()).with_fail_fast();
    let merge_planner_mailbox = merge_pipeline.merge_planner_mailbox().clone();
    let (_merge_pipeline_mailbox, merge_pipeline_handle) =
        universe.spawn_builder().spawn(merge_pipeline);

    let mut indexing_pipelines = Vec::with_capacity(num_pipelines.get());
    for _ in 0..num_pipelines.get() {
        let pipeline_uid = PipelineUid::random();
        let pipeline_id = IndexingPipelineId {
            index_uid: index_uid.clone(),
            source_id: source_config.source_id.clone(),
            node_id: node_id.clone(),
            pipeline_uid,
        };
        let indexing_directory = temp_dir::Builder::default()
            .join(&index_uid.index_id)
            .join(&index_uid.incarnation_id.to_string())
            .join(&source_config.source_id)
            .join(&pipeline_uid.to_string())
            .tempdir_in(&indexing_root_directory)
            .context("failed to create indexing pipeline directory")?;
        let pipeline_params = IndexingPipelineParams {
            pipeline_id,
            metastore: metastore.clone(),
            storage: storage.clone(),
            doc_mapper: doc_mapper.clone(),
            indexing_directory,
            indexing_settings: index_config.indexing_settings.clone(),
            fingerprinter_opt: fingerprinter_opt.clone(),
            split_store: split_store.clone(),
            max_concurrent_split_uploads_index,
            cooperative_indexing_permits: cooperative_indexing_permits.clone(),
            indexing_io_throughput_limiter_opt: indexing_io_throughput_limiter_opt.clone(),
            merge_policy: merge_policy.clone(),
            retention_policy: retention_policy.clone(),
            merge_planner_mailbox_opt: Some(merge_planner_mailbox.clone()),
            max_concurrent_split_uploads_merge,
            source_config: source_config.clone(),
            source_storage_resolver: storage_resolver.clone(),
            ingester_pool: IngesterPool::default(),
            queues_dir_path: queues_dir_path.clone(),
            params_fingerprint,
            event_broker: event_broker.clone(),
        };
        let mut pipeline = IndexingPipeline::new(pipeline_params).with_fail_fast();
        if fail_on_invalid_doc {
            pipeline = pipeline.with_fail_on_invalid_doc();
        }
        if let Some(source_factory) = &custom_source_factory_opt {
            pipeline = pipeline.with_source_factory(source_factory.clone());
        }
        let (_mailbox, handle) = universe.spawn_builder().spawn(pipeline);
        indexing_pipelines.push(handle);
    }

    Ok(LocalIndexingPipelines {
        indexing_pipelines,
        merge_pipeline: merge_pipeline_handle,
    })
}
