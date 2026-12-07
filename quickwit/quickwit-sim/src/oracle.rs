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

//! Ground-truth ledger and property-coverage helpers for simulation tests.
//!
//! Inspired by FoundationDB / Antithesis property verification:
//! - `always` invariants must hold whenever checked.
//! - `sometimes` properties verify that fault/recovery paths actually fired during a test run so
//!   chaos tests cannot silently pass by doing nothing.

use std::collections::{BTreeMap, BTreeSet};

use serde_json::Value as JsonValue;

use crate::env::SimSeed;

/// A single document tracked by [`GroundTruthModel`].
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TrackedDoc {
    /// Monotonic document identifier assigned by the workload generator.
    pub doc_id: u64,
    /// Target Quickwit index identifier.
    pub index_id: String,
    /// Event timestamp (unix seconds) for time-range pruning checks.
    pub timestamp_secs: i64,
    /// Full JSON payload ingested into Quickwit.
    pub payload: JsonValue,
}

/// Lightweight ground-truth ledger maintained alongside a simulation run.
///
/// Distinguishes between documents whose ingest call succeeded (`committed_docs`) versus
/// documents whose ingest call errored or timed out (`uncertain_docs`, which may or may not
/// have persisted before a crash).
#[derive(Clone, Debug, Default)]
pub struct GroundTruthModel {
    /// Documents guaranteed to be acknowledged by Quickwit.
    pub committed_docs: BTreeMap<u64, TrackedDoc>,
    /// Documents whose ingest outcome was ambiguous due to a crash or partition.
    pub uncertain_docs: BTreeMap<u64, TrackedDoc>,
    /// Documents explicitly deleted via delete tasks.
    pub deleted_doc_ids: BTreeSet<u64>,
}

impl GroundTruthModel {
    /// Records a batch of documents whose ingest request returned success.
    pub fn record_committed(&mut self, docs: impl IntoIterator<Item = TrackedDoc>) {
        for doc in docs {
            self.uncertain_docs.remove(&doc.doc_id);
            self.committed_docs.insert(doc.doc_id, doc);
        }
    }

    /// Records a batch of documents whose ingest request errored or timed out.
    pub fn record_uncertain(&mut self, docs: impl IntoIterator<Item = TrackedDoc>) {
        for doc in docs {
            if !self.committed_docs.contains_key(&doc.doc_id) {
                self.uncertain_docs.insert(doc.doc_id, doc);
            }
        }
    }
}

/// Failure report produced when an invariant check detects a bug.
#[derive(Clone, Debug, thiserror::Error)]
#[error("invariant `{invariant_name}` violated at step {step} (SIM_SEED={seed}): {details}")]
pub struct InvariantViolation {
    /// Seed required to replay the exact failing run.
    pub seed: SimSeed,
    /// Simulation step at which the violation was observed.
    pub step: u64,
    /// Stable invariant identifier (for example `no_lost_committed_docs`).
    pub invariant_name: String,
    /// Human-readable diagnostic diff or context.
    pub details: String,
}

/// Tracks `always` and `sometimes` assertion coverage across a simulation run.
#[derive(Clone, Debug, Default)]
pub struct AssertionStats {
    /// Count of passed `always` invariant checks per invariant name.
    pub always_passed: BTreeMap<String, u64>,
    /// Count of times each `sometimes` property (e.g. recovery path) was reached.
    pub sometimes_reached: BTreeMap<String, u64>,
}

impl AssertionStats {
    /// Records a passing `always` check.
    pub fn record_always(&mut self, name: impl Into<String>) {
        *self.always_passed.entry(name.into()).or_insert(0) += 1;
    }

    /// Records that a `sometimes` scenario actually occurred.
    pub fn record_sometimes(&mut self, name: impl Into<String>) {
        *self.sometimes_reached.entry(name.into()).or_insert(0) += 1;
    }

    /// Verifies that every `sometimes` property in `required` was reached at least once.
    pub fn assert_required_sometimes(
        &self,
        seed: SimSeed,
        step: u64,
        required: &[&str],
    ) -> Result<(), InvariantViolation> {
        for &property in required {
            if self.sometimes_reached.get(property).copied().unwrap_or(0) == 0 {
                return Err(InvariantViolation {
                    seed,
                    step,
                    invariant_name: format!("sometimes:{property}"),
                    details: format!(
                        "required sometimes property `{property}` was never reached (observed: \
                         {:?})",
                        self.sometimes_reached
                    ),
                });
            }
        }
        Ok(())
    }
}
