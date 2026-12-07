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

    /// Checks safety invariants that must hold even while faults are active or commits are in
    /// flight: no duplicate `doc_id`s and no phantom (never-sent or deleted) `doc_id`s.
    pub fn verify_online_doc_ids(
        &self,
        seed: SimSeed,
        step: u64,
        observed_doc_ids: &[u64],
        stats: &mut AssertionStats,
    ) -> Result<(), InvariantViolation> {
        let mut seen = BTreeSet::new();
        let mut duplicates = Vec::new();
        let mut phantoms = Vec::new();
        for &doc_id in observed_doc_ids {
            if !seen.insert(doc_id) {
                duplicates.push(doc_id);
            }
            let is_known = self.committed_docs.contains_key(&doc_id)
                || self.uncertain_docs.contains_key(&doc_id);
            if !is_known || self.deleted_doc_ids.contains(&doc_id) {
                phantoms.push(doc_id);
            }
        }
        if !duplicates.is_empty() {
            return Err(InvariantViolation {
                seed,
                step,
                invariant_name: "no_duplicate_docs".to_string(),
                details: format!("observed duplicate doc_ids: {duplicates:?}"),
            });
        }
        if !phantoms.is_empty() {
            return Err(InvariantViolation {
                seed,
                step,
                invariant_name: "no_phantom_docs".to_string(),
                details: format!("observed unknown or deleted doc_ids: {phantoms:?}"),
            });
        }
        stats.record_always("no_duplicate_docs");
        stats.record_always("no_phantom_docs");
        Ok(())
    }

    /// Checks both online safety invariants and the durability invariant: every acknowledged
    /// (non-deleted) `doc_id` in `committed_docs` is present in `observed_doc_ids`.
    pub fn verify_quiescent_doc_ids(
        &self,
        seed: SimSeed,
        step: u64,
        observed_doc_ids: &[u64],
        stats: &mut AssertionStats,
    ) -> Result<(), InvariantViolation> {
        self.verify_online_doc_ids(seed, step, observed_doc_ids, stats)?;
        let observed_set: BTreeSet<u64> = observed_doc_ids.iter().copied().collect();
        let missing: Vec<u64> = self
            .committed_docs
            .keys()
            .copied()
            .filter(|doc_id| !self.deleted_doc_ids.contains(doc_id))
            .filter(|doc_id| !observed_set.contains(doc_id))
            .collect();
        if !missing.is_empty() {
            return Err(InvariantViolation {
                seed,
                step,
                invariant_name: "no_lost_committed_docs".to_string(),
                details: format!(
                    "missing {} committed doc_ids: {missing:?} (observed_count={}, \
                     committed_count={})",
                    missing.len(),
                    observed_doc_ids.len(),
                    self.committed_docs.len()
                ),
            });
        }
        stats.record_always("no_lost_committed_docs");
        Ok(())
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

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    fn tracked(doc_id: u64) -> TrackedDoc {
        TrackedDoc {
            doc_id,
            index_id: "idx".to_string(),
            timestamp_secs: 1_767_225_600 + doc_id as i64,
            payload: json!({ "doc_id": doc_id }),
        }
    }

    #[test]
    fn test_verify_doc_ids_detects_duplicates_phantoms_and_loss() {
        let seed = SimSeed(7);
        let mut model = GroundTruthModel::default();
        model.record_committed([tracked(1), tracked(2)]);
        model.record_uncertain([tracked(3)]);
        let mut stats = AssertionStats::default();

        // Valid: all committed docs plus optional uncertain doc.
        model
            .verify_quiescent_doc_ids(seed, 1, &[1, 2, 3], &mut stats)
            .unwrap();
        assert_eq!(stats.always_passed.get("no_duplicate_docs"), Some(&1));
        assert_eq!(stats.always_passed.get("no_phantom_docs"), Some(&1));
        assert_eq!(stats.always_passed.get("no_lost_committed_docs"), Some(&1));

        // Duplicate detection.
        let dup_err = model
            .verify_online_doc_ids(seed, 2, &[1, 1, 2], &mut stats)
            .unwrap_err();
        assert_eq!(dup_err.invariant_name, "no_duplicate_docs");

        // Phantom detection (never sent).
        let phantom_err = model
            .verify_online_doc_ids(seed, 3, &[1, 2, 99], &mut stats)
            .unwrap_err();
        assert_eq!(phantom_err.invariant_name, "no_phantom_docs");

        // Missing committed doc detection.
        let loss_err = model
            .verify_quiescent_doc_ids(seed, 4, &[1], &mut stats)
            .unwrap_err();
        assert_eq!(loss_err.invariant_name, "no_lost_committed_docs");
    }
}
