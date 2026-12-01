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

//! Deterministic Simulation Testing (DST) harness for Quickwit.
//!
//! `quickwit-sim` separates simulation concerns into clean, composable modules so the underlying
//! network/runtime simulator (e.g. `turmoil`) remains swappable and production crates depend only
//! on narrow seams in `quickwit-common` and `quickwit-transport`:
//!
//! 1. [`mod@env`] & [`turmoil_net`]: [`SimSeed`], [`SimNetwork`], [`TurmoilNetwork`],
//!    [`NodeEnvironment`], and [`SimEnv`].
//! 2. [`faults`], [`faulty_storage`], & [`faulty_metastore`]: Backend-agnostic [`FaultController`],
//!    composable [`StorageFaultController`] rules, [`StorageIoStats`], [`FaultyStorage`], and
//!    [`FaultyMetastore`].
//! 3. [`cluster`]: [`SimCluster`] and [`SimClusterBuilder`] for declarative cluster topologies,
//!    coherent virtual cluster time, crash/bounce lifecycles, and network partitions.
//! 4. [`oracle`]: [`GroundTruthModel`], [`AssertionStats`], and seed-tagged [`InvariantViolation`]
//!    helpers for verifying safety and coverage properties.

pub mod cluster;
pub mod env;
pub mod faults;
pub mod faulty_metastore;
pub mod faulty_storage;
pub mod oracle;
mod sim_clock;
pub mod storage_faults;
pub mod turmoil_net;

pub use cluster::{
    HostId, HostSpec, LinkConfig, NodeSpawner, NodeState, SimCluster, SimClusterBuilder,
};
pub use env::{
    ChitchatTransportFactory, ClientFuture, HostAddrs, HostFactory, HostFuture, NodeEnvironment,
    RngProvider, RuntimeEnv, SimClock, SimEnv, SimNetwork, SimSeed, SystemClock, VirtualClock,
};
pub use faults::{FaultController, FaultDecision, FaultProfile};
pub use faulty_metastore::{FaultyMetastore, FaultyMetastoreFactory};
pub use faulty_storage::{FaultyStorage, FaultyStorageFactory};
pub use oracle::{AssertionStats, GroundTruthModel, InvariantViolation, TrackedDoc};
pub use storage_faults::{
    FaultRuleAction, StorageFaultController, StorageIoStats, StorageIoStatsSnapshot, StorageOp,
    StorageOpKind, StorageOpMatcher,
};
pub use turmoil_net::{
    TurmoilChitchatTransport, TurmoilListenerResolver, TurmoilNetwork, TurmoilNetworkConfig,
    TurmoilTcpConnector,
};

/// Top-level error returned by simulation harness operations.
#[derive(Debug, thiserror::Error)]
pub enum SimError {
    /// A requested simulated host does not exist in the cluster topology.
    #[error("unknown simulated host `{0}`")]
    UnknownHost(HostId),
    /// Invalid node lifecycle transition (for example, booting an already running host).
    #[error("invalid lifecycle transition for host `{host}`: {reason}")]
    InvalidLifecycleTransition {
        /// Host whose transition was rejected.
        host: HostId,
        /// Explanation of why the transition is invalid.
        reason: String,
    },
    /// A system invariant failed during simulation or quiescence verification.
    #[error(transparent)]
    InvariantViolation(#[from] InvariantViolation),
    /// Underlying harness or Quickwit error.
    #[error(transparent)]
    Other(#[from] anyhow::Error),
}
