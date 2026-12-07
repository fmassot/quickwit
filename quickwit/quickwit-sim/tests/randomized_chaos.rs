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

//! Seeded randomized chaos campaign (`SIM_SEED`, `SIM_SEEDS`, `SIM_STEPS`) exercising a 4-node
//! Quickwit cluster with interleaved worker crashes, network partitions, and composable storage
//! faults while checking online safety and post-heal durability invariants.

mod common;

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use common::{
    QuickwitServeSpawner, create_test_index, fetch_all_doc_ids, ingest_tracked_batch,
    wait_for_quiescent_doc_ids, wait_for_ready_cluster,
};
use quickwit_config::service::QuickwitService;
use quickwit_sim::{
    AssertionStats, FaultProfile, FaultRuleAction, GroundTruthModel, HostId, NodeState,
    SimClusterBuilder, SimEnv, SimSeed, StorageOpMatcher, TurmoilNetwork, TurmoilNetworkConfig,
};
use rand::RngExt;

fn run_randomized_chaos_seed(seed: SimSeed, num_steps: u64) -> anyhow::Result<()> {
    let network_config = TurmoilNetworkConfig {
        simulation_duration: Duration::from_secs(480),
        tick_duration: Duration::from_millis(25),
        ..Default::default()
    };
    let network = TurmoilNetwork::new(seed, network_config);
    let env = SimEnv::new(seed, Box::new(network));

    let node_0 = HostId::new("node-0");
    let node_1 = HostId::new("node-1");
    let node_2 = HostId::new("node-2");
    let node_3 = HostId::new("node-3");

    let mut cluster = SimClusterBuilder::new("sim-random-chaos")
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

    let step_req = Arc::new(AtomicUsize::new(0));
    let step_ack = Arc::new(AtomicUsize::new(0));
    let step_req_client = Arc::clone(&step_req);
    let step_ack_client = Arc::clone(&step_ack);
    let assertions = Arc::new(Mutex::new(AssertionStats::default()));
    let assertions_client = Arc::clone(&assertions);
    let mut workload_rng = seed.derive_sub_seed("chaos-workload").into_rng();

    cluster.register_client(
        "random-chaos-client",
        Box::pin(async move {
            wait_for_ready_cluster(&[addr_0, addr_1, addr_2, addr_3], 4).await?;
            let index_id = "random-chaos-logs";
            create_test_index(addr_0, index_id, 1).await?;

            let mut model = GroundTruthModel::default();
            let mut next_doc_id = 0u64;
            let search_addrs = [addr_1, addr_2, addr_3];

            for step in 1..=num_steps {
                step_req_client.store(step as usize, Ordering::SeqCst);
                while step_ack_client.load(Ordering::SeqCst) < step as usize {
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }

                let batch_size = workload_rng.random_range(1u64..=3u64);
                let target_addr = search_addrs[workload_rng.random_range(0..search_addrs.len())];
                let res = ingest_tracked_batch(
                    target_addr,
                    index_id,
                    "auto",
                    next_doc_id,
                    batch_size,
                    &format!("step-{step}"),
                    Duration::from_secs(6),
                    &mut model,
                )
                .await;
                next_doc_id += batch_size;
                if res.is_ok() {
                    assertions_client
                        .lock()
                        .unwrap()
                        .record_sometimes("ingested_batch");
                }

                // Online safety check: even during faults, never observe duplicate or phantom docs.
                let max_hits = (next_doc_id as usize + 32).max(64);
                if let Ok(Ok(doc_ids)) = tokio::time::timeout(
                    Duration::from_secs(4),
                    fetch_all_doc_ids(addr_3, index_id, "simdoc", max_hits),
                )
                .await
                {
                    let mut guard = assertions_client.lock().unwrap();
                    model.verify_online_doc_ids(seed, step, &doc_ids, &mut guard)?;
                    guard.record_sometimes("online_search_checked");
                }

                tokio::time::sleep(Duration::from_millis(400)).await;
            }

            let heal_token = (num_steps + 1) as usize;
            step_req_client.store(heal_token, Ordering::SeqCst);
            while step_ack_client.load(Ordering::SeqCst) < heal_token {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }

            wait_for_ready_cluster(&[addr_0, addr_1, addr_2, addr_3], 4).await?;

            // Use `commit=auto` on pure `Searcher` `node-3` (which does not run
            // `ShardPositionsService`, so `commit=wait_for` hangs) and verify full commit
            // visibility via `wait_for_quiescent_doc_ids` below. Retry briefly while HTTP/2
            // keepalive recycles any partitioned simulated TCP stream and shard metadata gossip
            // settles.
            let mut final_ok = false;
            let mut last_final_err = String::new();
            for attempt in 0..10u64 {
                match ingest_tracked_batch(
                    addr_3,
                    index_id,
                    "auto",
                    next_doc_id,
                    2,
                    &format!("final-quiesce-{attempt}"),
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
                        next_doc_id += 2;
                        last_final_err = err;
                        tokio::time::sleep(Duration::from_secs(1)).await;
                    }
                }
            }
            anyhow::ensure!(final_ok, "post-heal final batch failed: {last_final_err}");
            assertions_client
                .lock()
                .unwrap()
                .record_sometimes("ingested_batch");

            let mut stats = assertions_client.lock().unwrap().clone();
            wait_for_quiescent_doc_ids(
                &search_addrs,
                index_id,
                &model,
                seed,
                num_steps + 1,
                &mut stats,
                100,
                Duration::from_millis(500),
            )
            .await?;
            *assertions_client.lock().unwrap() = stats;
            Ok(())
        }),
    );

    let mut nemesis_rng = seed.derive_sub_seed("chaos-nemesis").into_rng();
    let workers = [node_1.clone(), node_2.clone()];
    let mut handled_step = 0usize;
    let heal_token = (num_steps + 1) as usize;

    loop {
        let requested = step_req.load(Ordering::SeqCst);
        if requested > handled_step {
            if requested == heal_token {
                cluster.heal_all();
                cluster.storage_faults().clear_rules();
                cluster
                    .storage_faults()
                    .set_profile(FaultProfile::default());
                cluster
                    .metastore_faults()
                    .set_profile(FaultProfile::default());
                for worker in &workers {
                    if cluster.host_state(worker)? == NodeState::Crashed {
                        cluster.bounce_host(worker)?;
                    }
                }
            } else {
                let action_roll: u8 = nemesis_rng.random_range(0..6);
                let worker_idx = nemesis_rng.random_range(0..workers.len());
                let worker = &workers[worker_idx];
                let other_worker = &workers[1 - worker_idx];
                match action_roll {
                    0 => {
                        if cluster.host_state(worker)? == NodeState::Running
                            && cluster.host_state(other_worker)? == NodeState::Running
                        {
                            cluster.crash_host(worker)?;
                            assertions
                                .lock()
                                .unwrap()
                                .record_sometimes("fault_injected");
                        }
                    }
                    1 => {
                        if cluster.host_state(worker)? == NodeState::Crashed {
                            cluster.bounce_host(worker)?;
                        }
                    }
                    2 => {
                        cluster.partition(worker, &node_0)?;
                        assertions
                            .lock()
                            .unwrap()
                            .record_sometimes("fault_injected");
                    }
                    3 => {
                        cluster.heal(worker, &node_0)?;
                    }
                    4 => {
                        cluster.storage_faults().add_rule(
                            StorageOpMatcher::put_suffix(".split"),
                            FaultRuleAction::InjectTransientError,
                            Some(1),
                        );
                        cluster.storage_faults().set_profile(FaultProfile {
                            min_latency: Duration::from_millis(5),
                            max_latency: Duration::from_millis(25),
                            ..Default::default()
                        });
                        assertions
                            .lock()
                            .unwrap()
                            .record_sometimes("fault_injected");
                    }
                    _ => {
                        cluster.heal_all();
                        cluster
                            .storage_faults()
                            .set_profile(FaultProfile::default());
                    }
                }
            }
            handled_step = requested;
            step_ack.store(handled_step, Ordering::SeqCst);
        }
        if cluster.step_network()? {
            break;
        }
    }

    let stats = assertions.lock().unwrap();
    stats.assert_required_sometimes(
        seed,
        num_steps + 1,
        &["ingested_batch", "fault_injected", "online_search_checked"],
    )?;
    Ok(())
}

/// Runs a deterministic randomized chaos campaign across one or more seeds (`SIM_SEED`,
/// `SIM_SEEDS`, `SIM_STEPS`).
#[test]
fn test_seeded_randomized_chaos_campaign() -> anyhow::Result<()> {
    let base_seed = SimSeed::from_env_or(31_337);
    let num_seeds: u64 = std::env::var("SIM_SEEDS")
        .ok()
        .and_then(|val| val.parse().ok())
        .unwrap_or(1);
    let num_steps: u64 = std::env::var("SIM_STEPS")
        .ok()
        .and_then(|val| val.parse().ok())
        .unwrap_or(10);

    for offset in 0..num_seeds {
        let seed = SimSeed(base_seed.0.wrapping_add(offset));
        if let Err(err) = run_randomized_chaos_seed(seed, num_steps) {
            anyhow::bail!(
                "randomized chaos failed for SIM_SEED={seed}: {err:#}\nReproduce with: \
                 SIM_SEED={seed} SIM_STEPS={num_steps} cargo test -p quickwit-sim --test \
                 randomized_chaos test_seeded_randomized_chaos_campaign"
            );
        }
    }
    Ok(())
}
