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

//! Shared test helpers for `quickwit-sim` integration tests.

use std::net::SocketAddr;
use std::time::Duration;

use anyhow::{Context, bail};
use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::Method;
use hyper_util::rt::TokioIo;
use quickwit_config::NodeConfig;
use quickwit_serve::{
    ServeEnv, ServeTransport, do_nothing_env_filter_reload_fn, serve_quickwit_with_env,
};
use quickwit_sim::{
    AssertionStats, GroundTruthModel, HostFuture, NodeEnvironment, NodeSpawner, SimSeed, TrackedDoc,
};
use quickwit_transport::ChannelFactory;
use serde_json::{Value as JsonValue, json};

/// Spawns real Quickwit nodes inside `turmoil` virtual hosts via `serve_quickwit_with_env`.
pub struct QuickwitServeSpawner;

impl NodeSpawner for QuickwitServeSpawner {
    fn build_node_future(
        &self,
        mut node_config: NodeConfig,
        node_env: NodeEnvironment,
    ) -> HostFuture {
        Box::pin(async move {
            // `turmoil::net::TcpStream` does not retransmit dropped TCP segments after a link
            // partition heals (`StreamSocket::buffer` stalls on the missing `seq` forever).
            // Enabling tonic HTTP/2 keepalive allows client channels to detect wedged simulated
            // TCP connections and transparently reconnect once the partition is repaired.
            if node_config.grpc_config.keep_alive.is_none() {
                node_config.grpc_config.keep_alive = Some(quickwit_config::KeepAliveConfig {
                    interval: "2s".to_string().try_into()?,
                    timeout: "1s".to_string().try_into()?,
                });
            }
            let channel_factory =
                ChannelFactory::with_connector(&node_config.grpc_config, node_env.tcp_connector)?;
            let serve_env = ServeEnv {
                transport: ServeTransport {
                    listener_resolver: node_env.listener_resolver,
                    channel_factory,
                    chitchat_transport: node_env.chitchat_transport,
                },
                actor_runtime_handle_opt: Some(tokio::runtime::Handle::current()),
                runtime_env: node_env.runtime_env,
            };
            let pending_shutdown = Box::pin(std::future::pending::<()>());
            let _exit_statuses = serve_quickwit_with_env(
                node_config,
                node_env.runtimes_config,
                node_env.metastore_resolver,
                node_env.storage_resolver,
                serve_env,
                pending_shutdown,
                do_nothing_env_filter_reload_fn(),
            )
            .await?;
            Ok(())
        })
    }
}

/// Sends an HTTP/1.1 request over a `turmoil` simulated TCP stream.
pub async fn sim_http_request(
    addr: SocketAddr,
    method: Method,
    path: &str,
    body: Option<String>,
) -> anyhow::Result<(u16, String)> {
    let stream = turmoil::net::TcpStream::connect(addr)
        .await
        .with_context(|| format!("failed to connect to {addr}"))?;
    let io = TokioIo::new(stream);
    let (mut sender, conn) = hyper::client::conn::http1::handshake(io).await?;
    tokio::spawn(async move {
        let _ = conn.await;
    });

    let mut builder = hyper::Request::builder()
        .method(method)
        .uri(path)
        .header("host", addr.to_string());
    let payload = match body {
        Some(text) => {
            builder = builder.header("content-type", "application/json");
            Bytes::from(text)
        }
        None => Bytes::new(),
    };
    let request = builder.body(Full::new(payload))?;
    let response = sender.send_request(request).await?;
    let status = response.status().as_u16();
    let body_bytes = response.into_body().collect().await?.to_bytes();
    let body_text = String::from_utf8_lossy(&body_bytes).into_owned();
    Ok((status, body_text))
}

/// Polls `/health/readyz` across `addrs` and `/api/v1/cluster` until `expected_ready` nodes
/// converge.
pub async fn wait_for_ready_cluster(
    addrs: &[SocketAddr],
    expected_ready: usize,
) -> anyhow::Result<JsonValue> {
    let mut last_status_summary = String::new();
    for _attempt in 0..200 {
        let mut all_ready = true;
        let mut ready_statuses = Vec::new();
        for addr in addrs {
            match sim_http_request(*addr, Method::GET, "/health/readyz", None).await {
                Ok((200, _)) => ready_statuses.push(format!("{addr}:200")),
                Ok((code, body)) => {
                    ready_statuses.push(format!("{addr}:{code}({body})"));
                    all_ready = false;
                }
                Err(err) => {
                    ready_statuses.push(format!("{addr}:err({err:#})"));
                    all_ready = false;
                }
            }
        }
        let cluster_res = sim_http_request(addrs[0], Method::GET, "/api/v1/cluster", None).await;
        last_status_summary = format!("ready={ready_statuses:?}, cluster={cluster_res:?}");
        if all_ready
            && let Ok((200, ref body)) = cluster_res
            && let Ok(cluster_json) = serde_json::from_str::<JsonValue>(body)
            && let Some(ready_nodes) = cluster_json
                .get("ready_nodes")
                .and_then(|value| value.as_array())
            && ready_nodes.len() >= expected_ready
        {
            return Ok(cluster_json);
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    bail!(
        "cluster did not converge to {expected_ready} ready nodes in time; \
         last={last_status_summary}"
    )
}

/// Creates a minimal test index with `doc_id` (`u64`, fast) and `message` (`text`).
#[allow(dead_code)]
pub async fn create_test_index(
    addr: SocketAddr,
    index_id: &str,
    commit_timeout_secs: u64,
) -> anyhow::Result<()> {
    let index_config = json!({
        "version": "0.8",
        "index_id": index_id,
        "doc_mapping": {
            "field_mappings": [
                { "name": "doc_id", "type": "u64", "fast": true },
                { "name": "message", "type": "text" }
            ]
        },
        "indexing_settings": { "commit_timeout_secs": commit_timeout_secs },
        "search_settings": { "default_search_fields": ["message"] }
    });
    let (status, body) = sim_http_request(
        addr,
        Method::POST,
        "/api/v1/indexes",
        Some(index_config.to_string()),
    )
    .await?;
    anyhow::ensure!(status == 200, "create_index failed ({status}): {body}");
    Ok(())
}

/// Builds `count` deterministic [`TrackedDoc`] entries starting at `start_doc_id`.
#[allow(dead_code)]
pub fn build_tracked_batch(
    index_id: &str,
    start_doc_id: u64,
    count: u64,
    tag: &str,
) -> Vec<TrackedDoc> {
    (start_doc_id..start_doc_id + count)
        .map(|doc_id| TrackedDoc {
            doc_id,
            index_id: index_id.to_string(),
            timestamp_secs: 1_767_225_600 + doc_id as i64,
            payload: json!({
                "doc_id": doc_id,
                "message": format!("simdoc {tag} {doc_id}")
            }),
        })
        .collect()
}

/// Serializes `docs` as NDJSON for `/api/v1/<index>/ingest`.
#[allow(dead_code)]
pub fn format_ndjson(docs: &[TrackedDoc]) -> String {
    docs.iter()
        .map(|doc| doc.payload.to_string())
        .collect::<Vec<String>>()
        .join("\n")
}

/// Sends an NDJSON ingest batch with a bounded virtual-time timeout, recording HTTP 200 responses
/// as committed in `model` and any non-200 response or transport error/timeout as uncertain.
#[allow(dead_code, clippy::too_many_arguments)]
pub async fn ingest_tracked_batch(
    addr: SocketAddr,
    index_id: &str,
    commit_mode: &str,
    batch_start: u64,
    batch_size: u64,
    tag: &str,
    request_timeout: Duration,
    model: &mut GroundTruthModel,
) -> Result<(), String> {
    let docs = build_tracked_batch(index_id, batch_start, batch_size, tag);
    let payload = format_ndjson(&docs);
    let path = format!("/api/v1/{index_id}/ingest?commit={commit_mode}");
    let res = tokio::time::timeout(
        request_timeout,
        sim_http_request(addr, Method::POST, &path, Some(payload)),
    )
    .await;
    match res {
        Ok(Ok((200, _))) => {
            model.record_committed(docs);
            Ok(())
        }
        Ok(Ok((status, body))) => {
            model.record_uncertain(docs);
            Err(format!("HTTP {status}: {body}"))
        }
        Ok(Err(err)) => {
            model.record_uncertain(docs);
            Err(format!("transport error: {err:#}"))
        }
        Err(_) => {
            model.record_uncertain(docs);
            Err(format!("timed out after {request_timeout:?}"))
        }
    }
}

/// Searches `index_id` via REST and returns the raw list of returned `doc_id`s (preserving any
/// duplicates so [`GroundTruthModel`] can flag double-indexing).
#[allow(dead_code)]
pub async fn fetch_all_doc_ids(
    addr: SocketAddr,
    index_id: &str,
    query: &str,
    max_hits: usize,
) -> anyhow::Result<Vec<u64>> {
    let path = format!("/api/v1/{index_id}/search?query={query}&max_hits={max_hits}");
    let (status, body) = sim_http_request(addr, Method::GET, &path, None).await?;
    anyhow::ensure!(status == 200, "search on {addr} failed ({status}): {body}");
    let parsed: JsonValue = serde_json::from_str(&body)?;
    let total_hits = parsed["num_hits"].as_u64().unwrap_or(0) as usize;
    anyhow::ensure!(
        total_hits <= max_hits,
        "search truncated: total_hits={total_hits} > max_hits={max_hits}"
    );
    let hits = parsed["hits"]
        .as_array()
        .context("search response missing `hits` array")?;
    let mut doc_ids = Vec::with_capacity(hits.len());
    for hit in hits {
        let doc_id = hit["doc_id"]
            .as_u64()
            .with_context(|| format!("search hit missing u64 `doc_id`: {hit}"))?;
        doc_ids.push(doc_id);
    }
    Ok(doc_ids)
}

/// Extracts the highest reported `generation_id` for `node_id` from `/api/v1/cluster` JSON.
#[allow(dead_code)]
pub fn node_generation_id(cluster_json: &JsonValue, node_id: &str) -> Option<u64> {
    cluster_json["ready_nodes"].as_array().and_then(|nodes| {
        nodes
            .iter()
            .filter(|entry| entry["node_id"] == node_id)
            .filter_map(|entry| entry["generation_id"].as_u64())
            .max()
    })
}

/// Polls every searcher in `search_addrs` until all committed documents in `model` are searchable
/// and verifies `no_duplicate_docs`, `no_phantom_docs`, and `no_lost_committed_docs`.
#[allow(dead_code, clippy::too_many_arguments)]
pub async fn wait_for_quiescent_doc_ids(
    search_addrs: &[SocketAddr],
    index_id: &str,
    model: &GroundTruthModel,
    seed: SimSeed,
    step: u64,
    stats: &mut AssertionStats,
    max_attempts: usize,
    poll_interval: Duration,
) -> anyhow::Result<()> {
    let max_hits = (model.committed_docs.len() + model.uncertain_docs.len() + 64).max(128);
    let mut last_err = String::new();
    for _attempt in 0..max_attempts {
        let mut all_ok = true;
        for &addr in search_addrs {
            match fetch_all_doc_ids(addr, index_id, "simdoc", max_hits).await {
                Ok(doc_ids) => {
                    let mut probe_stats = AssertionStats::default();
                    if let Err(violation) =
                        model.verify_quiescent_doc_ids(seed, step, &doc_ids, &mut probe_stats)
                    {
                        // Duplicate or phantom docs are immediate safety violations—fail fast.
                        if violation.invariant_name != "no_lost_committed_docs" {
                            return Err(violation.into());
                        }
                        last_err = format!("{addr}: {violation}");
                        all_ok = false;
                        break;
                    }
                }
                Err(err) => {
                    last_err = format!("{addr}: {err:#}");
                    all_ok = false;
                    break;
                }
            }
        }
        if all_ok {
            for &addr in search_addrs {
                let doc_ids = fetch_all_doc_ids(addr, index_id, "simdoc", max_hits).await?;
                model.verify_quiescent_doc_ids(seed, step, &doc_ids, stats)?;
            }
            return Ok(());
        }
        tokio::time::sleep(poll_interval).await;
    }
    bail!(
        "cluster failed quiescence doc_id check for SIM_SEED={seed} after {max_attempts} polls: \
         {last_err}"
    )
}
