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
use quickwit_sim::{HostFuture, NodeEnvironment, NodeSpawner};
use quickwit_transport::ChannelFactory;
use serde_json::Value as JsonValue;

/// Spawns real Quickwit nodes inside `turmoil` virtual hosts via `serve_quickwit_with_env`.
pub struct QuickwitServeSpawner;

impl NodeSpawner for QuickwitServeSpawner {
    fn build_node_future(&self, node_config: NodeConfig, node_env: NodeEnvironment) -> HostFuture {
        Box::pin(async move {
            let channel_factory =
                ChannelFactory::with_connector(&node_config.grpc_config, node_env.tcp_connector)?;
            let serve_env = ServeEnv {
                transport: ServeTransport {
                    listener_resolver: node_env.listener_resolver,
                    channel_factory,
                    chitchat_transport: node_env.chitchat_transport,
                },
                actor_runtime_handle_opt: Some(tokio::runtime::Handle::current()),
                clock: node_env.clock,
                rng: node_env.rng,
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
