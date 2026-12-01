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

//! Backend-agnostic probabilistic fault injection primitives.
//!
//! Hidden contract:
//! - Every fault decision is drawn from a seeded [`RngProvider`] owned by [`FaultController`],
//!   never thread-local OS entropy.
//! - Storage-specific I/O byte counters and path-matching rules live in [`crate::faulty_storage`],
//!   keeping [`FaultController`] clean and reusable across backends (object storage, metastore,
//!   etc.).

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, RwLock};
use std::time::Duration;

use quickwit_common::rand::RngProvider;
use rand::RngExt;

use crate::env::SimSeed;

/// Configurable fault probabilities and latency bounds applied to a backend.
#[derive(Clone, Debug, Default)]
pub struct FaultProfile {
    /// When `true`, every operation fails immediately as a simulated outage.
    pub unavailable: bool,
    /// Probability in `[0.0, 1.0]` of injecting a transient I/O or RPC error.
    pub error_rate: f64,
    /// Probability in `[0.0, 1.0]` of injecting a timeout error.
    pub timeout_rate: f64,
    /// Minimum artificial latency added to each operation.
    pub min_latency: Duration,
    /// Maximum artificial latency added to each operation.
    pub max_latency: Duration,
}

/// Outcome decided by [`FaultController::decide`] before executing a backend call.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum FaultDecision {
    /// Proceed with the operation after sleeping for `latency`.
    Proceed {
        /// Simulated backend latency.
        latency: Duration,
    },
    /// Fail with a transient internal/unavailable error after `latency`.
    InjectTransientError {
        /// Latency elapsed before the error is surfaced.
        latency: Duration,
    },
    /// Fail with a timeout error after `latency`.
    InjectTimeout {
        /// Latency elapsed before timing out.
        latency: Duration,
    },
}

/// Shared handle allowing tests and chaos drivers to mutate fault profiles at runtime
/// and observe total injected faults for a backend.
#[derive(Clone, Debug)]
pub struct FaultController {
    profile: Arc<RwLock<FaultProfile>>,
    rng: RngProvider,
    injected_faults: Arc<AtomicU64>,
}

impl FaultController {
    /// Creates a controller with a clean (zero-fault) profile and a seeded RNG.
    pub fn new(seed: SimSeed) -> Self {
        Self {
            profile: Arc::new(RwLock::new(FaultProfile::default())),
            rng: RngProvider::seeded(seed.0),
            injected_faults: Arc::new(AtomicU64::new(0)),
        }
    }

    /// Replaces the active [`FaultProfile`].
    pub fn set_profile(&self, new_profile: FaultProfile) {
        let mut guard = self.profile.write().expect("FaultProfile lock poisoned");
        *guard = new_profile;
    }

    /// Returns a copy of the active [`FaultProfile`].
    pub fn profile(&self) -> FaultProfile {
        self.profile
            .read()
            .expect("FaultProfile lock poisoned")
            .clone()
    }

    /// Convenience helper for toggling a full outage on or off.
    pub fn set_unavailable(&self, unavailable: bool) {
        let mut guard = self.profile.write().expect("FaultProfile lock poisoned");
        guard.unavailable = unavailable;
    }

    /// Records an externally triggered fault (for example a deterministic rule hit).
    pub fn record_injected_fault(&self) {
        self.injected_faults.fetch_add(1, Ordering::Relaxed);
    }

    /// Returns the total number of faults injected through this controller.
    pub fn injected_faults(&self) -> u64 {
        self.injected_faults.load(Ordering::Relaxed)
    }

    /// Samples a deterministic [`FaultDecision`] for the next operation.
    pub fn decide(&self) -> FaultDecision {
        let profile = self.profile();
        let latency = self.sample_latency(&profile);
        if profile.unavailable {
            self.record_injected_fault();
            return FaultDecision::InjectTransientError { latency };
        }
        let roll: f64 = self.rng.with_rng(|rng| rng.random::<f64>());
        if roll < profile.timeout_rate {
            self.record_injected_fault();
            return FaultDecision::InjectTimeout { latency };
        }
        if roll < profile.timeout_rate + profile.error_rate {
            self.record_injected_fault();
            return FaultDecision::InjectTransientError { latency };
        }
        FaultDecision::Proceed { latency }
    }

    fn sample_latency(&self, profile: &FaultProfile) -> Duration {
        if profile.max_latency <= profile.min_latency {
            return profile.min_latency;
        }
        let min_micros = profile.min_latency.as_micros() as u64;
        let max_micros = profile.max_latency.as_micros() as u64;
        let sampled_micros = self
            .rng
            .with_rng(|rng| rng.random_range(min_micros..=max_micros));
        Duration::from_micros(sampled_micros)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_fault_controller_is_deterministic_for_seed() {
        let profile = FaultProfile {
            unavailable: false,
            error_rate: 0.3,
            timeout_rate: 0.2,
            min_latency: Duration::from_millis(1),
            max_latency: Duration::from_millis(20),
        };
        let controller_a = FaultController::new(SimSeed(1337));
        let controller_b = FaultController::new(SimSeed(1337));
        controller_a.set_profile(profile.clone());
        controller_b.set_profile(profile);

        let decisions_a: Vec<FaultDecision> = (0..50).map(|_| controller_a.decide()).collect();
        let decisions_b: Vec<FaultDecision> = (0..50).map(|_| controller_b.decide()).collect();
        assert_eq!(decisions_a, decisions_b);
    }
}
