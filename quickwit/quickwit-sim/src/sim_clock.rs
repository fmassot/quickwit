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

//! Coherent cluster-wide virtual wall clock synced from [`crate::SimNetwork::elapsed`].

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use quickwit_common::clock::Clock;

/// Cluster-wide virtual wall clock anchored at a deterministic epoch and advanced from the
/// simulator's elapsed virtual time on every tick.
///
/// All nodes in a [`crate::SimCluster`] observe the same coherent baseline wall time without
/// artificial multi-hour skew when a host bounces.
#[derive(Debug)]
pub(crate) struct SimClusterClock {
    epoch_nanos: u64,
    elapsed_nanos: AtomicU64,
}

impl SimClusterClock {
    pub(crate) fn new(epoch_secs: u64) -> Self {
        Self {
            epoch_nanos: epoch_secs * 1_000_000_000,
            elapsed_nanos: AtomicU64::new(0),
        }
    }

    pub(crate) fn sync_elapsed(&self, elapsed: Duration) {
        let nanos = u64::try_from(elapsed.as_nanos()).unwrap_or(u64::MAX);
        self.elapsed_nanos.store(nanos, Ordering::Release);
    }

    pub(crate) fn current_nanos(&self) -> u64 {
        self.epoch_nanos
            .saturating_add(self.elapsed_nanos.load(Ordering::Acquire))
    }
}

/// Per-host-boot [`Clock`] backed by [`SimClusterClock`] with a 1ns monotonic floor so
/// `GenerationId` strictly increases even if a host bounces within the exact same simulator tick.
#[derive(Debug)]
pub(crate) struct HostBootClock {
    cluster_clock: Arc<SimClusterClock>,
    min_nanos: u64,
}

impl HostBootClock {
    pub(crate) fn for_next_boot(
        cluster_clock: Arc<SimClusterClock>,
        last_boot_nanos: &AtomicU64,
    ) -> Self {
        let now_nanos = cluster_clock.current_nanos();
        let prev = last_boot_nanos.load(Ordering::Acquire);
        let min_nanos = now_nanos.max(prev.saturating_add(1));
        last_boot_nanos.store(min_nanos, Ordering::Release);
        Self {
            cluster_clock,
            min_nanos,
        }
    }
}

impl Clock for HostBootClock {
    fn now_system(&self) -> SystemTime {
        UNIX_EPOCH + Duration::from_nanos(self.now_unix_nanos())
    }

    fn now_unix_nanos(&self) -> u64 {
        self.cluster_clock.current_nanos().max(self.min_nanos)
    }
}
