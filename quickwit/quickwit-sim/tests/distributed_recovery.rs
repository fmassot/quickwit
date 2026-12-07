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

//! Targeted Phase 3 distributed recovery tests under `turmoil`:
//! - Multi-ingester crash failover, WAL recovery on bounce, and network partition healing.
//! - Dedicated control-plane crash, metastore reload, and shard reconciliation mid-ingest.

mod common;

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use common::{
    QuickwitServeSpawner, create_test_index, ingest_tracked_batch, node_generation_id,
    wait_for_quiescent_doc_ids, wait_for_ready_cluster,
};
use quickwit_config::service::QuickwitService;
use quickwit_sim::{
    AssertionStats, GroundTruthModel, HostId, SimClusterBuilder, SimEnv, SimSeed, TurmoilNetwork,
    TurmoilNetworkConfig,
};

async fn wait_for_phase(phase_gate: &AtomicUsize, target_phase: usize) {
    while phase_gate.load(Ordering::SeqCst) < target_phase {
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// Verifies multi-ingester Ingest V2 failover, WAL recovery on bounce, and network partition heal
/// with exact `doc_id` set invariants (`no_lost_committed_docs`, `no_duplicate_docs`,
/// `no_phantom_docs`) across all three searchers.
#[test]
fn test_multi_ingester_crash_partition_and_wal_recovery() -> anyhow::Result<()> {
    let seed = SimSeed::from_env_or(30_001);
    let network_config = TurmoilNetworkConfig {
        simulation_duration: Duration::from_secs(360),
        tick_duration: Duration::from_millis(20),
        ..Default::default()
    };
    let network = TurmoilNetwork::new(seed, network_config);
    let env = SimEnv::new(seed, Box::new(network));

    let node_0 = HostId::new("node-0");
    let node_1 = HostId::new("node-1");
    let node_2 = HostId::new("node-2");
    let node_3 = HostId::new("node-3");

    let mut cluster = SimClusterBuilder::new("sim-multi-ingester")
        .add_host(
            node_0.as_str(),
            [QuickwitService::Metastore, QuickwitService::ControlPlane],
        )
        .add_host(
            node_1.as_str(),
            [QuickwitService::Indexer, QuickwitService::Searcher],
        )
        .add_host(
            node_2.as_str(),
            [QuickwitService::Indexer, QuickwitService::Searcher],
        )
        .add_host(node_3.as_str(), [QuickwitService::Searcher])
        .build(env, Arc::new(QuickwitServeSpawner));

    cluster.boot_all()?;

    let addr_0 = cluster.host_addrs(&node_0)?.rest_addr;
    let addr_1 = cluster.host_addrs(&node_1)?.rest_addr;
    let addr_2 = cluster.host_addrs(&node_2)?.rest_addr;
    let addr_3 = cluster.host_addrs(&node_3)?.rest_addr;

    // Odd values are requested by client; even values are acknowledged by driver.
    let phase = Arc::new(AtomicUsize::new(0));
    let phase_client = Arc::clone(&phase);
    let assertions = Arc::new(Mutex::new(AssertionStats::default()));
    let assertions_client = Arc::clone(&assertions);

    cluster.register_client(
        "multi-ingester-client",
        Box::pin(async move {
            let initial_cluster =
                wait_for_ready_cluster(&[addr_0, addr_1, addr_2, addr_3], 4).await?;
            let initial_node1_gen = node_generation_id(&initial_cluster, "node-1")
                .expect("node-1 should report initial generation_id");

            let index_id = "multi-ingester-logs";
            create_test_index(addr_0, index_id, 1).await?;

            let mut model = GroundTruthModel::default();
            let mut next_doc_id = 0u64;

            // Phase A: route 4 batches through dedicated router node-3 across both ingesters.
            for batch_idx in 0..4u64 {
                let res = ingest_tracked_batch(
                    addr_3,
                    index_id,
                    "auto",
                    next_doc_id,
                    3,
                    &format!("clean-{batch_idx}"),
                    Duration::from_secs(15),
                    &mut model,
                )
                .await;
                next_doc_id += 3;
                if let Err(err) = res {
                    anyhow::bail!("initial clean batch {batch_idx} failed: {err}");
                }
            }

            // Phase B: ask driver to crash node-1, then keep ingesting via router node-3.
            phase_client.store(1, Ordering::SeqCst);
            wait_for_phase(&phase_client, 2).await;

            let mut failover_succeeded = false;
            let mut last_failover_err = String::new();
            for attempt in 0..15u64 {
                let res = ingest_tracked_batch(
                    addr_3,
                    index_id,
                    "auto",
                    next_doc_id,
                    2,
                    &format!("failover-{attempt}"),
                    Duration::from_secs(10),
                    &mut model,
                )
                .await;
                next_doc_id += 2;
                match res {
                    Ok(()) => {
                        failover_succeeded = true;
                        assertions_client
                            .lock()
                            .unwrap()
                            .record_sometimes("failover_ingest_while_ingester_down");
                        break;
                    }
                    Err(err) => {
                        last_failover_err = err;
                    }
                }
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
            anyhow::ensure!(
                failover_succeeded,
                "router never failed over to surviving node-2 while node-1 was crashed \
                 (SIM_SEED={seed}): {last_failover_err}"
            );

            // Phase C: bounce node-1 (WAL replay + monotonic generation) and partition node-2.
            phase_client.store(3, Ordering::SeqCst);
            wait_for_phase(&phase_client, 4).await;

            for attempt in 0..3u64 {
                let res = ingest_tracked_batch(
                    addr_3,
                    index_id,
                    "auto",
                    next_doc_id,
                    2,
                    &format!("partition-{attempt}"),
                    Duration::from_secs(5),
                    &mut model,
                )
                .await;
                next_doc_id += 2;
                if res.is_ok() {
                    assertions_client
                        .lock()
                        .unwrap()
                        .record_sometimes("ingest_during_partition");
                }
                tokio::time::sleep(Duration::from_millis(500)).await;
            }

            // Phase D: heal all links, verify convergence, monotonic gen_id, and exact doc_ids.
            phase_client.store(5, Ordering::SeqCst);
            wait_for_phase(&phase_client, 6).await;

            let healed_cluster =
                wait_for_ready_cluster(&[addr_0, addr_1, addr_2, addr_3], 4).await?;
            let bounced_node1_gen = node_generation_id(&healed_cluster, "node-1")
                .expect("node-1 should report generation_id after bounce");
            anyhow::ensure!(
                bounced_node1_gen > initial_node1_gen,
                "expected bounced node-1 generation ({bounced_node1_gen}) > initial \
                 ({initial_node1_gen})"
            );

            // Use `commit=auto` when routing through pure `Searcher` `node-3` and verify full
            // commit visibility via `wait_for_quiescent_doc_ids` below. (`commit=wait_for` /
            // `commit=force` on non-Indexer/non-ControlPlane nodes currently hangs in
            // `PublishTracker::wait_publish_complete` because `quickwit-serve` only starts
            // `ShardPositionsService` when `Indexer` or `ControlPlane` is enabled.)
            // Retry briefly while `node-3`'s HTTP/2 keepalive reconnects post-partition and
            // Chitchat shard metadata finishes propagating.
            let mut final_ok = false;
            let mut last_final_err = String::new();
            for attempt in 0..10u64 {
                match ingest_tracked_batch(
                    addr_3,
                    index_id,
                    "auto",
                    next_doc_id,
                    3,
                    &format!("post-heal-{attempt}"),
                    Duration::from_secs(15),
                    &mut model,
                )
                .await
                {
                    Ok(()) => {
                        final_ok = true;
                        break;
                    }
                    Err(err) => {
                        next_doc_id += 3;
                        last_final_err = err;
                        tokio::time::sleep(Duration::from_secs(1)).await;
                    }
                }
            }
            anyhow::ensure!(
                final_ok,
                "post-heal ingest failed (SIM_SEED={seed}): {last_final_err}"
            );

            let mut stats = assertions_client.lock().unwrap().clone();
            wait_for_quiescent_doc_ids(
                &[addr_1, addr_2, addr_3],
                index_id,
                &model,
                seed,
                6,
                &mut stats,
                80,
                Duration::from_millis(500),
            )
            .await?;
            *assertions_client.lock().unwrap() = stats;
            Ok(())
        }),
    );

    loop {
        match phase.load(Ordering::SeqCst) {
            1 => {
                cluster.crash_host(&node_1)?;
                phase.store(2, Ordering::SeqCst);
            }
            3 => {
                cluster.bounce_host(&node_1)?;
                cluster.partition(&node_2, &node_0)?;
                cluster.partition(&node_2, &node_3)?;
                phase.store(4, Ordering::SeqCst);
            }
            5 => {
                cluster.heal_all();
                phase.store(6, Ordering::SeqCst);
            }
            _ => {}
        }
        if cluster.step_network()? {
            break;
        }
    }

    let stats = assertions.lock().unwrap();
    stats.assert_required_sometimes(seed, 6, &["failover_ingest_while_ingester_down"])?;
    assert!(
        stats
            .always_passed
            .get("no_lost_committed_docs")
            .copied()
            .unwrap_or(0)
            >= 3
    );
    Ok(())
}

/// Verifies that crashing and bouncing a dedicated `ControlPlane` host reloads its model from the
/// metastore, reconciles existing shards across ingesters, and preserves exact `doc_id` parity.
#[test]
fn test_control_plane_crash_and_shard_reconcile() -> anyhow::Result<()> {
    let seed = SimSeed::from_env_or(30_002);
    let network_config = TurmoilNetworkConfig {
        simulation_duration: Duration::from_secs(300),
        tick_duration: Duration::from_millis(20),
        ..Default::default()
    };
    let network = TurmoilNetwork::new(seed, network_config);
    let env = SimEnv::new(seed, Box::new(network));

    let node_0 = HostId::new("node-0");
    let node_1 = HostId::new("node-1");
    let node_2 = HostId::new("node-2");
    let node_3 = HostId::new("node-3");

    let mut cluster = SimClusterBuilder::new("sim-cp-crash")
        .add_host(node_0.as_str(), [QuickwitService::Metastore])
        .add_host(node_1.as_str(), [QuickwitService::ControlPlane])
        .add_host(
            node_2.as_str(),
            [QuickwitService::Indexer, QuickwitService::Searcher],
        )
        .add_host(
            node_3.as_str(),
            [QuickwitService::Indexer, QuickwitService::Searcher],
        )
        .build(env, Arc::new(QuickwitServeSpawner));

    cluster.boot_all()?;

    let addr_0 = cluster.host_addrs(&node_0)?.rest_addr;
    let addr_1 = cluster.host_addrs(&node_1)?.rest_addr;
    let addr_2 = cluster.host_addrs(&node_2)?.rest_addr;
    let addr_3 = cluster.host_addrs(&node_3)?.rest_addr;

    let phase = Arc::new(AtomicUsize::new(0));
    let phase_client = Arc::clone(&phase);
    let assertions = Arc::new(Mutex::new(AssertionStats::default()));
    let assertions_client = Arc::clone(&assertions);

    cluster.register_client(
        "cp-crash-client",
        Box::pin(async move {
            let initial_cluster =
                wait_for_ready_cluster(&[addr_0, addr_1, addr_2, addr_3], 4).await?;
            let initial_cp_gen = node_generation_id(&initial_cluster, "node-1")
                .expect("control-plane node-1 should report generation_id");

            let index_id = "cp-recovery-logs";
            create_test_index(addr_1, index_id, 1).await?;

            let mut model = GroundTruthModel::default();
            let batch_1_res = ingest_tracked_batch(
                addr_2,
                index_id,
                "wait_for",
                0,
                5,
                "before-cp-crash",
                Duration::from_secs(20),
                &mut model,
            )
            .await;
            if let Err(err) = batch_1_res {
                anyhow::bail!("pre-crash batch failed: {err}");
            }

            phase_client.store(1, Ordering::SeqCst);
            wait_for_phase(&phase_client, 2).await;

            let recovered_cluster =
                wait_for_ready_cluster(&[addr_0, addr_1, addr_2, addr_3], 4).await?;
            let bounced_cp_gen = node_generation_id(&recovered_cluster, "node-1")
                .expect("control-plane node-1 should report generation_id after bounce");
            anyhow::ensure!(
                bounced_cp_gen > initial_cp_gen,
                "expected bounced control-plane gen ({bounced_cp_gen}) > initial \
                 ({initial_cp_gen})"
            );

            let mut next_doc_id = 5u64;
            let mut post_crash_ok = false;
            let mut last_post_crash_err = String::new();
            for attempt in 0..10u64 {
                let res = ingest_tracked_batch(
                    addr_3,
                    index_id,
                    "wait_for",
                    next_doc_id,
                    4,
                    &format!("after-cp-crash-{attempt}"),
                    Duration::from_secs(20),
                    &mut model,
                )
                .await;
                next_doc_id += 4;
                match res {
                    Ok(()) => {
                        post_crash_ok = true;
                        break;
                    }
                    Err(err) => {
                        last_post_crash_err = err;
                    }
                }
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
            anyhow::ensure!(
                post_crash_ok,
                "ingest never recovered after control-plane bounce (SIM_SEED={seed}): \
                 {last_post_crash_err}"
            );

            let mut stats = AssertionStats::default();
            wait_for_quiescent_doc_ids(
                &[addr_2, addr_3],
                index_id,
                &model,
                seed,
                2,
                &mut stats,
                80,
                Duration::from_millis(500),
            )
            .await?;
            stats.record_sometimes("control_plane_recovered_and_ingested");
            *assertions_client.lock().unwrap() = stats;
            Ok(())
        }),
    );

    loop {
        if phase.load(Ordering::SeqCst) == 1 {
            cluster.crash_host(&node_1)?;
            for _tick in 0..25 {
                if cluster.step_network()? {
                    return Ok(());
                }
            }
            cluster.bounce_host(&node_1)?;
            phase.store(2, Ordering::SeqCst);
        }
        if cluster.step_network()? {
            break;
        }
    }

    let stats = assertions.lock().unwrap();
    stats.assert_required_sometimes(seed, 2, &["control_plane_recovered_and_ingested"])?;
    Ok(())
}
