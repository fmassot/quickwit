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

//! End-to-end simulation test running real Quickwit nodes (`serve_quickwit_with_env`)
//! inside `turmoil` with Chitchat gossip, gRPC, REST, `FaultyStorage`, and `FaultyMetastore`.

mod common;

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use common::{QuickwitServeSpawner, sim_http_request, wait_for_ready_cluster};
use hyper::Method;
use quickwit_config::service::QuickwitService;
use quickwit_sim::{
    HostId, SimClusterBuilder, SimEnv, SimSeed, TurmoilNetwork, TurmoilNetworkConfig,
};
use serde_json::{Value as JsonValue, json};

#[test]
fn test_turmoil_multi_node_ingest_search_and_chaos() -> anyhow::Result<()> {
    let seed = SimSeed::from_env_or(2026);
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

    let mut cluster = SimClusterBuilder::new("sim-cluster-1")
        .add_host(
            node_0.as_str(),
            [
                QuickwitService::Metastore,
                QuickwitService::ControlPlane,
                QuickwitService::Indexer,
                QuickwitService::Searcher,
                QuickwitService::Janitor,
            ],
        )
        .add_host(
            node_1.as_str(),
            [QuickwitService::Searcher, QuickwitService::Indexer],
        )
        .add_host(
            node_2.as_str(),
            [QuickwitService::Searcher, QuickwitService::Indexer],
        )
        .build(env, Arc::new(QuickwitServeSpawner));

    cluster.boot_all()?;

    let addr_0 = cluster.host_addrs(&node_0)?.rest_addr;
    let addr_1 = cluster.host_addrs(&node_1)?.rest_addr;
    let addr_2 = cluster.host_addrs(&node_2)?.rest_addr;
    let storage_stats = cluster.storage_faults().stats();

    let ready_for_chaos = Arc::new(AtomicBool::new(false));
    let ready_for_chaos_client = Arc::clone(&ready_for_chaos);
    let chaos_done = Arc::new(AtomicBool::new(false));
    let chaos_done_client = Arc::clone(&chaos_done);

    cluster.register_client(
        "workload-client",
        Box::pin(async move {
            wait_for_ready_cluster(&[addr_0, addr_1, addr_2], 3).await?;

            // 1. Create an index via REST on node-0.
            let index_config = json!({
                "version": "0.8",
                "index_id": "sim-logs",
                "doc_mapping": {
                    "field_mappings": [
                        { "name": "doc_id", "type": "u64", "fast": true },
                        { "name": "message", "type": "text" }
                    ]
                },
                "indexing_settings": {
                    "commit_timeout_secs": 1
                },
                "search_settings": {
                    "default_search_fields": ["message"]
                }
            });
            let (create_status, create_body) = sim_http_request(
                addr_0,
                Method::POST,
                "/api/v1/indexes",
                Some(index_config.to_string()),
            )
            .await?;
            anyhow::ensure!(
                create_status == 200,
                "expected 200 creating index, got {create_status}: {create_body}"
            );

            // 2. Ingest 5 documents with commit=force.
            let ndjson_payload = (0..5)
                .map(|doc_id| {
                    json!({
                        "doc_id": doc_id,
                        "message": format!("quickwit turmoil simulation event {doc_id}")
                    })
                    .to_string()
                })
                .collect::<Vec<String>>()
                .join("\n");
            let (ingest_status, ingest_body) = sim_http_request(
                addr_0,
                Method::POST,
                "/api/v1/sim-logs/ingest?commit=force",
                Some(ndjson_payload),
            )
            .await?;
            anyhow::ensure!(
                ingest_status == 200,
                "expected 200 ingesting docs, got {ingest_status}: {ingest_body}"
            );

            // 3. Search from a different node (node-1) to exercise distributed root/leaf gRPC.
            let (search_status, search_body) = sim_http_request(
                addr_1,
                Method::GET,
                "/api/v1/sim-logs/search?query=turmoil",
                None,
            )
            .await?;
            anyhow::ensure!(
                search_status == 200,
                "expected 200 searching from node-1, got {search_status}: {search_body}"
            );
            let parsed_search: JsonValue = serde_json::from_str(&search_body)?;
            let num_hits = parsed_search["num_hits"].as_u64().unwrap_or(0);
            anyhow::ensure!(
                num_hits == 5,
                "expected 5 hits before chaos, got {num_hits}"
            );

            // Signal the driver thread to inject a partition + crash/bounce.
            ready_for_chaos_client.store(true, Ordering::SeqCst);
            while !chaos_done_client.load(Ordering::SeqCst) {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }

            // 4. Verify search still returns all 5 committed docs after partition + bounce
            //    recovery.
            wait_for_ready_cluster(&[addr_0, addr_1, addr_2], 3).await?;
            let (post_status, post_body) = sim_http_request(
                addr_2,
                Method::GET,
                "/api/v1/sim-logs/search?query=turmoil",
                None,
            )
            .await?;
            anyhow::ensure!(
                post_status == 200,
                "expected 200 searching from node-2 post-chaos, got {post_status}: {post_body}"
            );
            let parsed_post: JsonValue = serde_json::from_str(&post_body)?;
            let post_hits = parsed_post["num_hits"].as_u64().unwrap_or(0);
            anyhow::ensure!(
                post_hits == 5,
                "expected 5 hits after chaos recovery, got {post_hits}"
            );

            Ok(())
        }),
    );

    // Step the simulation loop, injecting partition + crash/bounce once the client signals ready.
    let mut injected_chaos = false;
    loop {
        if !injected_chaos && ready_for_chaos.load(Ordering::SeqCst) {
            cluster.partition(&node_2, &node_0)?;
            cluster.partition(&node_2, &node_1)?;
            cluster.crash_host(&node_1)?;
            for _tick in 0..20 {
                if cluster.step_network()? {
                    break;
                }
            }
            cluster.bounce_host(&node_1)?;
            cluster.heal_all();
            injected_chaos = true;
            chaos_done.store(true, Ordering::SeqCst);
        }
        if cluster.step_network()? {
            break;
        }
    }

    assert!(injected_chaos, "chaos sequence should have executed");
    let io_snapshot = storage_stats.snapshot();
    assert!(
        io_snapshot.put_requests > 0,
        "expected FaultyStorage to observe split puts, got {io_snapshot:?}"
    );
    assert!(
        io_snapshot.get_requests > 0,
        "expected FaultyStorage to observe split reads, got {io_snapshot:?}"
    );

    Ok(())
}
