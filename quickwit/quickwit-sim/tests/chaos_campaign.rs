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

//! Determinism, backend fault-injection recovery, and oracle coverage tests.

mod common;

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use common::{QuickwitServeSpawner, sim_http_request, wait_for_ready_cluster};
use hyper::Method;
use quickwit_config::service::QuickwitService;
use quickwit_sim::{
    AssertionStats, FaultProfile, GroundTruthModel, HostId, InvariantViolation, SimClusterBuilder,
    SimEnv, SimSeed, StorageIoStatsSnapshot, TrackedDoc, TurmoilNetwork, TurmoilNetworkConfig,
};
use serde_json::{Value as JsonValue, json};

/// Runs a seeded 3-node ingest + search scenario and returns deterministic observables:
/// `(node_id -> generation_id, StorageIoStatsSnapshot)`.
fn run_seeded_scenario(
    seed: SimSeed,
) -> anyhow::Result<(BTreeMap<String, u64>, StorageIoStatsSnapshot)> {
    let network_config = TurmoilNetworkConfig {
        simulation_duration: Duration::from_secs(120),
        tick_duration: Duration::from_millis(10),
        ..Default::default()
    };
    let network = TurmoilNetwork::new(seed, network_config);
    let env = SimEnv::new(seed, Box::new(network));

    let node_0 = HostId::new("node-0");
    let node_1 = HostId::new("node-1");
    let node_2 = HostId::new("node-2");

    let mut cluster = SimClusterBuilder::new("sim-determinism")
        .add_host(
            node_0.as_str(),
            [
                QuickwitService::Metastore,
                QuickwitService::ControlPlane,
                QuickwitService::Indexer,
                QuickwitService::Searcher,
            ],
        )
        .add_host(node_1.as_str(), [QuickwitService::Searcher])
        .add_host(node_2.as_str(), [QuickwitService::Searcher])
        .build(env, Arc::new(QuickwitServeSpawner));

    cluster.boot_all()?;

    let addr_0 = cluster.host_addrs(&node_0)?.rest_addr;
    let addr_1 = cluster.host_addrs(&node_1)?.rest_addr;
    let addr_2 = cluster.host_addrs(&node_2)?.rest_addr;
    let storage_stats = cluster.storage_faults().stats();
    let generations_out: Arc<Mutex<BTreeMap<String, u64>>> = Arc::new(Mutex::new(BTreeMap::new()));
    let generations_client = Arc::clone(&generations_out);

    cluster.register_client(
        "determinism-client",
        Box::pin(async move {
            let cluster_json = wait_for_ready_cluster(&[addr_0, addr_1, addr_2], 3).await?;
            if let Some(ready_nodes) = cluster_json["ready_nodes"].as_array() {
                let mut map = generations_client.lock().unwrap();
                for node_entry in ready_nodes {
                    if let (Some(node_id), Some(generation_id)) = (
                        node_entry["node_id"].as_str(),
                        node_entry["generation_id"].as_u64(),
                    ) {
                        map.insert(node_id.to_string(), generation_id);
                    }
                }
            }

            let index_config = json!({
                "version": "0.8",
                "index_id": "det-logs",
                "doc_mapping": {
                    "field_mappings": [
                        { "name": "doc_id", "type": "u64", "fast": true },
                        { "name": "message", "type": "text" }
                    ]
                },
                "indexing_settings": { "commit_timeout_secs": 1 },
                "search_settings": { "default_search_fields": ["message"] }
            });
            let (status, body) = sim_http_request(
                addr_0,
                Method::POST,
                "/api/v1/indexes",
                Some(index_config.to_string()),
            )
            .await?;
            anyhow::ensure!(status == 200, "create_index failed ({status}): {body}");

            let payload = (0..4)
                .map(|doc_id| {
                    json!({
                        "doc_id": doc_id,
                        "message": format!("deterministic event {doc_id}")
                    })
                    .to_string()
                })
                .collect::<Vec<String>>()
                .join("\n");
            let (status, body) = sim_http_request(
                addr_0,
                Method::POST,
                "/api/v1/det-logs/ingest?commit=force",
                Some(payload),
            )
            .await?;
            anyhow::ensure!(status == 200, "ingest failed ({status}): {body}");

            let (status, body) = sim_http_request(
                addr_1,
                Method::GET,
                "/api/v1/det-logs/search?query=deterministic",
                None,
            )
            .await?;
            anyhow::ensure!(status == 200, "search failed ({status}): {body}");
            let parsed: JsonValue = serde_json::from_str(&body)?;
            anyhow::ensure!(parsed["num_hits"].as_u64() == Some(4));
            Ok(())
        }),
    );

    cluster.run_until_clients_complete()?;
    let generations = generations_out.lock().unwrap().clone();
    Ok((generations, storage_stats.snapshot()))
}

#[test]
fn test_deterministic_generation_ids_and_io_stats_for_same_seed() -> anyhow::Result<()> {
    let seed = SimSeed::from_env_or(4242);
    let (generations_a, io_a) = run_seeded_scenario(seed)?;
    let (generations_b, io_b) = run_seeded_scenario(seed)?;

    assert_eq!(generations_a.len(), 3, "expected 3 ready node generations");
    assert_eq!(
        generations_a, generations_b,
        "GenerationIds must be identical across runs with SIM_SEED={seed}"
    );
    assert!(io_a.put_requests > 0 && io_a.get_requests > 0);
    assert_eq!(
        io_a.put_requests, io_b.put_requests,
        "storage put count must be repeatable for SIM_SEED={seed}"
    );
    assert_eq!(
        io_a.get_requests, io_b.get_requests,
        "storage get count must be repeatable for SIM_SEED={seed}"
    );
    Ok(())
}

#[test]
fn test_backend_fault_injection_and_ground_truth_recovery() -> anyhow::Result<()> {
    let seed = SimSeed::from_env_or(7777);
    let network_config = TurmoilNetworkConfig {
        simulation_duration: Duration::from_secs(180),
        tick_duration: Duration::from_millis(10),
        ..Default::default()
    };
    let network = TurmoilNetwork::new(seed, network_config);
    let env = SimEnv::new(seed, Box::new(network));

    let node_0 = HostId::new("node-0");
    let node_1 = HostId::new("node-1");

    let mut cluster = SimClusterBuilder::new("sim-faults")
        .add_host(
            node_0.as_str(),
            [
                QuickwitService::Metastore,
                QuickwitService::ControlPlane,
                QuickwitService::Indexer,
                QuickwitService::Searcher,
            ],
        )
        .add_host(node_1.as_str(), [QuickwitService::Searcher])
        .build(env, Arc::new(QuickwitServeSpawner));

    cluster.boot_all()?;

    let addr_0 = cluster.host_addrs(&node_0)?.rest_addr;
    let addr_1 = cluster.host_addrs(&node_1)?.rest_addr;
    let storage_faults = cluster.storage_faults().clone();
    let metastore_faults = cluster.metastore_faults().clone();
    let assertions = Arc::new(Mutex::new(AssertionStats::default()));
    let assertions_client = Arc::clone(&assertions);

    cluster.register_client(
        "fault-workload",
        Box::pin(async move {
            wait_for_ready_cluster(&[addr_0, addr_1], 2).await?;

            let index_config = json!({
                "version": "0.8",
                "index_id": "fault-logs",
                "doc_mapping": {
                    "field_mappings": [
                        { "name": "doc_id", "type": "u64", "fast": true },
                        { "name": "message", "type": "text" }
                    ]
                },
                "indexing_settings": { "commit_timeout_secs": 1 },
                "search_settings": { "default_search_fields": ["message"] }
            });
            let (status, body) = sim_http_request(
                addr_0,
                Method::POST,
                "/api/v1/indexes",
                Some(index_config.to_string()),
            )
            .await?;
            anyhow::ensure!(status == 200, "create_index failed ({status}): {body}");

            let mut model = GroundTruthModel::default();

            // Batch 1: clean ingest before faults.
            let batch_1: Vec<TrackedDoc> = (0..3)
                .map(|doc_id| TrackedDoc {
                    doc_id,
                    index_id: "fault-logs".to_string(),
                    timestamp_secs: 1_767_225_600 + doc_id as i64,
                    payload: json!({
                        "doc_id": doc_id,
                        "message": format!("fault batch1 {doc_id}")
                    }),
                })
                .collect();
            let payload_1 = batch_1
                .iter()
                .map(|doc| doc.payload.to_string())
                .collect::<Vec<String>>()
                .join("\n");
            let (status, body) = sim_http_request(
                addr_0,
                Method::POST,
                "/api/v1/fault-logs/ingest?commit=force",
                Some(payload_1),
            )
            .await?;
            anyhow::ensure!(status == 200, "batch 1 failed ({status}): {body}");
            model.record_committed(batch_1);

            // Inject a temporary metastore outage and verify search fails cleanly rather than
            // returning silently truncated results.
            metastore_faults.set_unavailable(true);
            let outage_res = sim_http_request(
                addr_1,
                Method::GET,
                "/api/v1/fault-logs/search?query=batch1",
                None,
            )
            .await?;
            if outage_res.0 >= 500 {
                assertions_client
                    .lock()
                    .unwrap()
                    .record_sometimes("metastore_outage_surfaced_5xx");
            }
            metastore_faults.set_unavailable(false);

            // Inject latency on object storage for Batch 2 and verify clean ingest + search.
            storage_faults.set_profile(FaultProfile {
                unavailable: false,
                error_rate: 0.0,
                timeout_rate: 0.0,
                min_latency: Duration::from_millis(5),
                max_latency: Duration::from_millis(20),
            });
            let batch_2: Vec<TrackedDoc> = (3..6)
                .map(|doc_id| TrackedDoc {
                    doc_id,
                    index_id: "fault-logs".to_string(),
                    timestamp_secs: 1_767_225_600 + doc_id as i64,
                    payload: json!({
                        "doc_id": doc_id,
                        "message": format!("fault batch2 {doc_id}")
                    }),
                })
                .collect();
            let payload_2 = batch_2
                .iter()
                .map(|doc| doc.payload.to_string())
                .collect::<Vec<String>>()
                .join("\n");
            let (status, body) = sim_http_request(
                addr_0,
                Method::POST,
                "/api/v1/fault-logs/ingest?commit=force",
                Some(payload_2),
            )
            .await?;
            anyhow::ensure!(status == 200, "batch 2 failed ({status}): {body}");
            model.record_committed(batch_2);

            // Quiescence invariant: every committed document in the ground-truth model must be
            // searchable after faults heal.
            let (status, body) = sim_http_request(
                addr_1,
                Method::GET,
                "/api/v1/fault-logs/search?query=fault&max_hits=20",
                None,
            )
            .await?;
            anyhow::ensure!(status == 200, "final search failed ({status}): {body}");
            let parsed: JsonValue = serde_json::from_str(&body)?;
            let observed_hits = parsed["num_hits"].as_u64().unwrap_or(0) as usize;
            if observed_hits != model.committed_docs.len() {
                return Err(InvariantViolation {
                    seed,
                    step: 1,
                    invariant_name: "no_lost_committed_docs".to_string(),
                    details: format!(
                        "expected {} committed docs, observed {observed_hits}",
                        model.committed_docs.len()
                    ),
                }
                .into());
            }
            assertions_client
                .lock()
                .unwrap()
                .record_always("no_lost_committed_docs");
            Ok(())
        }),
    );

    cluster.run_until_clients_complete()?;

    let final_assertions = assertions.lock().unwrap().clone();
    final_assertions.assert_required_sometimes(seed, 1, &["metastore_outage_surfaced_5xx"])?;
    assert_eq!(
        final_assertions.always_passed.get("no_lost_committed_docs"),
        Some(&1)
    );
    assert!(
        cluster.metastore_faults().injected_faults() > 0,
        "expected metastore outage to inject at least one fault"
    );

    Ok(())
}
