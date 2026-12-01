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

//! Storage-specific fault rules, stall coordination, and deterministic I/O counters.

use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, RwLock};
use std::time::Duration;

use tokio::sync::Notify;

use crate::env::SimSeed;
use crate::faults::{FaultController, FaultDecision, FaultProfile};

/// Kind of object-storage operation intercepted by [`crate::FaultyStorage`].
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum StorageOpKind {
    /// `Storage::check_connectivity`.
    CheckConnectivity,
    /// `Storage::put`.
    Put,
    /// Read operations (`get_slice`, `get_slice_into`, `get_slice_stream`, `get_all`, `copy_to`).
    Get,
    /// `Storage::delete` or `Storage::bulk_delete`.
    Delete,
    /// `Storage::list`.
    List,
    /// `Storage::file_num_bytes`.
    FileNumBytes,
}

/// Description of an intercepted storage call passed to [`StorageOpMatcher`].
#[derive(Clone, Copy, Debug)]
pub struct StorageOp<'a> {
    /// Kind of operation being executed.
    pub kind: StorageOpKind,
    /// Target object path (if applicable).
    pub path: Option<&'a Path>,
}

/// Composable predicate matching intercepted [`StorageOp`] calls.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum StorageOpMatcher {
    /// Matches every storage operation.
    Any,
    /// Matches any operation of the given [`StorageOpKind`].
    Kind(StorageOpKind),
    /// Matches `Put` operations whose path ends with `suffix` (for example `".split"`).
    PutSuffix(String),
    /// Matches operations of `kind` whose path starts with `prefix`.
    PathPrefix {
        /// Required operation kind.
        kind: StorageOpKind,
        /// Required path prefix.
        prefix: String,
    },
    /// Matches operations of `kind` whose path ends with `suffix`.
    PathSuffix {
        /// Required operation kind.
        kind: StorageOpKind,
        /// Required path suffix.
        suffix: String,
    },
}

impl StorageOpMatcher {
    /// Convenience constructor matching `Put` calls whose path ends with `suffix`.
    pub fn put_suffix(suffix: impl Into<String>) -> Self {
        Self::PutSuffix(suffix.into())
    }

    /// Returns `true` if `op` matches this predicate.
    pub fn matches(&self, op: StorageOp<'_>) -> bool {
        match self {
            Self::Any => true,
            Self::Kind(kind) => op.kind == *kind,
            Self::PutSuffix(suffix) => {
                op.kind == StorageOpKind::Put
                    && matches!(
                        op.path.and_then(|path| path.to_str()),
                        Some(path_str) if path_str.ends_with(suffix.as_str())
                    )
            }
            Self::PathPrefix { kind, prefix } => {
                op.kind == *kind
                    && matches!(
                        op.path.and_then(|path| path.to_str()),
                        Some(path_str) if path_str.starts_with(prefix.as_str())
                    )
            }
            Self::PathSuffix { kind, suffix } => {
                op.kind == *kind
                    && matches!(
                        op.path.and_then(|path| path.to_str()),
                        Some(path_str) if path_str.ends_with(suffix.as_str())
                    )
            }
        }
    }
}

/// Fault action triggered when a [`StorageOpMatcher`] matches an intercepted operation.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum FaultRuleAction {
    /// Return a transient `StorageErrorKind::Service` error immediately.
    InjectTransientError,
    /// Return a `StorageErrorKind::Timeout` error immediately.
    InjectTimeout,
    /// Hang the operation for `duration_opt` (or indefinitely until cancelled /
    /// [`StorageFaultController::release_stalled`] when `None`).
    Stall {
        /// Optional upper bound on how long the call stays stalled.
        duration_opt: Option<Duration>,
    },
}

#[derive(Clone, Debug)]
struct StorageFaultRule {
    matcher: StorageOpMatcher,
    action: FaultRuleAction,
    remaining_triggers: Option<u64>,
}

/// Deterministic I/O counters tracked across all simulated storage operations.
#[derive(Debug, Default)]
pub struct StorageIoStats {
    get_requests: AtomicU64,
    get_bytes: AtomicU64,
    put_requests: AtomicU64,
    put_bytes: AtomicU64,
    delete_requests: AtomicU64,
    list_requests: AtomicU64,
    injected_faults: AtomicU64,
}

/// Point-in-time copy of [`StorageIoStats`] suitable for assertions and diffing.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct StorageIoStatsSnapshot {
    /// Total read calls (`get_slice`, `get_all`, `copy_to`, etc.).
    pub get_requests: u64,
    /// Total bytes read from simulated object storage.
    pub get_bytes: u64,
    /// Total `put` calls.
    pub put_requests: u64,
    /// Total bytes written to simulated object storage.
    pub put_bytes: u64,
    /// Total `delete` / `bulk_delete` calls.
    pub delete_requests: u64,
    /// Total `list` calls.
    pub list_requests: u64,
    /// Total faults injected by the storage fault controller.
    pub injected_faults: u64,
}

impl StorageIoStats {
    /// Records a completed read of `num_bytes`.
    pub fn record_get(&self, num_bytes: u64) {
        self.get_requests.fetch_add(1, Ordering::Relaxed);
        self.get_bytes.fetch_add(num_bytes, Ordering::Relaxed);
    }

    /// Records a completed write of `num_bytes`.
    pub fn record_put(&self, num_bytes: u64) {
        self.put_requests.fetch_add(1, Ordering::Relaxed);
        self.put_bytes.fetch_add(num_bytes, Ordering::Relaxed);
    }

    /// Records a delete operation.
    pub fn record_delete(&self) {
        self.delete_requests.fetch_add(1, Ordering::Relaxed);
    }

    /// Records a list operation.
    pub fn record_list(&self) {
        self.list_requests.fetch_add(1, Ordering::Relaxed);
    }

    /// Records an injected fault.
    pub fn record_injected_fault(&self) {
        self.injected_faults.fetch_add(1, Ordering::Relaxed);
    }

    /// Returns a snapshot of all counters.
    pub fn snapshot(&self) -> StorageIoStatsSnapshot {
        StorageIoStatsSnapshot {
            get_requests: self.get_requests.load(Ordering::Relaxed),
            get_bytes: self.get_bytes.load(Ordering::Relaxed),
            put_requests: self.put_requests.load(Ordering::Relaxed),
            put_bytes: self.put_bytes.load(Ordering::Relaxed),
            delete_requests: self.delete_requests.load(Ordering::Relaxed),
            list_requests: self.list_requests.load(Ordering::Relaxed),
            injected_faults: self.injected_faults.load(Ordering::Relaxed),
        }
    }
}

/// Shared handle governing probabilistic faults, deterministic rules, stalls, and I/O counters
/// for [`crate::FaultyStorage`].
#[derive(Clone, Debug)]
pub struct StorageFaultController {
    faults: FaultController,
    stats: Arc<StorageIoStats>,
    rules: Arc<RwLock<Vec<StorageFaultRule>>>,
    stall_release_epoch: Arc<AtomicU64>,
    stall_release_notify: Arc<Notify>,
    stalled_ops: Arc<AtomicU64>,
}

impl StorageFaultController {
    /// Creates a clean storage fault controller with a seeded RNG.
    pub fn new(seed: SimSeed) -> Self {
        Self {
            faults: FaultController::new(seed),
            stats: Arc::new(StorageIoStats::default()),
            rules: Arc::new(RwLock::new(Vec::new())),
            stall_release_epoch: Arc::new(AtomicU64::new(0)),
            stall_release_notify: Arc::new(Notify::new()),
            stalled_ops: Arc::new(AtomicU64::new(0)),
        }
    }

    /// Replaces the active probabilistic [`FaultProfile`].
    pub fn set_profile(&self, new_profile: FaultProfile) {
        self.faults.set_profile(new_profile);
    }

    /// Returns a copy of the active [`FaultProfile`].
    pub fn profile(&self) -> FaultProfile {
        self.faults.profile()
    }

    /// Toggles a full object-storage outage on or off.
    pub fn set_unavailable(&self, unavailable: bool) {
        self.faults.set_unavailable(unavailable);
    }

    /// Adds a deterministic rule evaluated before probabilistic [`FaultProfile`] draws.
    ///
    /// When `max_triggers` is `Some(count)`, the rule fires at most `count` times and then
    /// expires automatically. When `None`, the rule fires until [`Self::clear_rules`].
    pub fn add_rule(
        &self,
        matcher: StorageOpMatcher,
        action: FaultRuleAction,
        max_triggers: Option<u64>,
    ) {
        let mut rules = self.rules.write().expect("storage rules lock poisoned");
        rules.push(StorageFaultRule {
            matcher,
            action,
            remaining_triggers: max_triggers,
        });
    }

    /// Removes all active deterministic rules.
    pub fn clear_rules(&self) {
        self.rules
            .write()
            .expect("storage rules lock poisoned")
            .clear();
    }

    /// Returns how many storage calls have been stalled by [`FaultRuleAction::Stall`].
    pub fn stalled_ops(&self) -> u64 {
        self.stalled_ops.load(Ordering::Acquire)
    }

    /// Releases any currently stalled storage operations.
    pub fn release_stalled(&self) {
        self.stall_release_epoch.fetch_add(1, Ordering::Release);
        self.stall_release_notify.notify_waiters();
    }

    /// Returns the shared [`StorageIoStats`] handle.
    pub fn stats(&self) -> Arc<StorageIoStats> {
        Arc::clone(&self.stats)
    }

    pub(crate) fn match_rule(&self, op: StorageOp<'_>) -> Option<FaultRuleAction> {
        let mut rules = self.rules.write().expect("storage rules lock poisoned");
        let mut matched_action = None;
        for rule in rules.iter_mut() {
            let can_trigger = match rule.remaining_triggers {
                Some(rem) => rem > 0,
                None => true,
            };
            if can_trigger && rule.matcher.matches(op) {
                if let Some(remaining) = rule.remaining_triggers.as_mut() {
                    *remaining -= 1;
                }
                matched_action = Some(rule.action);
                break;
            }
        }
        rules.retain(|rule| match rule.remaining_triggers {
            Some(rem) => rem > 0,
            None => true,
        });
        if matched_action.is_some() {
            self.faults.record_injected_fault();
            self.stats.record_injected_fault();
        }
        matched_action
    }

    pub(crate) fn decide_probabilistic(&self) -> FaultDecision {
        let decision = self.faults.decide();
        if !matches!(decision, FaultDecision::Proceed { .. }) {
            self.stats.record_injected_fault();
        }
        decision
    }

    pub(crate) async fn wait_stall(&self, duration_opt: Option<Duration>) {
        self.stalled_ops.fetch_add(1, Ordering::Release);
        let start_epoch = self.stall_release_epoch.load(Ordering::Acquire);
        let release_fut = async {
            loop {
                let notified = self.stall_release_notify.notified();
                tokio::pin!(notified);
                notified.as_mut().enable();
                if self.stall_release_epoch.load(Ordering::Acquire) != start_epoch {
                    return;
                }
                notified.await;
            }
        };
        match duration_opt {
            Some(duration) => {
                tokio::select! {
                    _ = tokio::time::sleep(duration) => {}
                    _ = release_fut => {}
                }
            }
            None => {
                release_fut.await;
            }
        }
    }
}
