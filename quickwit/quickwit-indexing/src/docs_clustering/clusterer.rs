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

//! Document sorting from per-document fingerprints.
//!
//! `DocIdClusterer` is the bridge between per-document fingerprints and Tantivy doc ID remapping.
//! The `Indexer` pushes each document's original doc ID with its optional fingerprint. During
//! split finalization, the clusterer turns those groups into the `DocIdMapping` used to write the
//! final segment layout.
//!
//! ```text
//! incoming docs in indexing order:
//!     doc 0 -> hashes [A, X]
//!     doc 1 -> hashes [A, Y]
//!     doc 2 -> hashes [B, X]
//!     doc 3 -> no fingerprint
//!     doc 4 -> hashes [A, X]
//!
//! sort groups:
//!     A:
//!       X: [0, 4]
//!       Y: [1]
//!     B:
//!       X: [2]
//!     unsorted: [3]
//!
//! final mapping:
//!     [0, 4, 1, 2, 3]
//! ```
//!
//! Groups are emitted largest first at every fingerprint level. Documents without a fingerprint are
//! kept in insertion order after the fingerprinted sort groups.

use std::cmp::Reverse;
use std::mem;
use std::num::NonZeroU64;

use fnv::FnvHashMap;
use quickwit_config::{ClusteringPolicy, DocsClusteringConfig, TimeBucketOrder};
use quickwit_metrics::{Labels, histogram};
use smallvec::SmallVec;
use tantivy::indexer::DocIdMapping;
use tantivy::{DateTime, DocId};

use super::Fingerprint;
use crate::metrics::DOCS_CLUSTER_GROUP_SIZE;

// We inline as many DocIds as possible to avoid heap allocations.
// This is done by calculating the inline capacity based on the size of the Vec<DocId> and the
// SmallVec<[DocId; 0]> overhead.
const DOC_IDS_INLINE_CAPACITY: usize = (mem::size_of::<Vec<DocId>>()
    - mem::size_of::<SmallVec<[DocId; 0]>>())
    / mem::size_of::<DocId>();
type ClusterDocIds = SmallVec<[DocId; DOC_IDS_INLINE_CAPACITY]>;
const _: () = assert!(mem::size_of::<ClusterDocIds>() == mem::size_of::<Vec<DocId>>());

/// Matches `tantivy_columnar::column_values::u64_based::BLOCKWISE_LINEAR_BLOCK_SIZE`.
/// Sibling leaf clusters smaller than one 512-doc fast-field block are pooled and sorted by
/// timestamp together when their combined count reaches at least 512 docs, avoiding timestamp
/// sawtooths across rare sub-block templates while keeping parent attributes grouped.
const FAST_FIELD_LINEAR_BLOCK_DOCS: usize = 512;

#[derive(Clone, Copy, Debug)]
enum LevelPolicy {
    TimeBucket {
        interval_secs: NonZeroU64,
        order: TimeBucketOrder,
    },
    Fingerprint,
}

#[derive(Default)]
pub struct DocIdClusterer {
    root: ClusterGroup,
    unclustered_docs: ClusterDocIds,
    /// Empty when constructed via [`Self::default`] (pure dynamic-depth fingerprint mode).
    levels: SmallVec<[LevelPolicy; 6]>,
    /// When `Some`, leaf clusters sort their `doc_ids` stably by document timestamp.
    leaf_timestamp_order: Option<TimeBucketOrder>,
    /// Per-`DocId` nanosecond timestamps, populated only when `leaf_timestamp_order.is_some()`.
    doc_timestamps_ns: Vec<i64>,
}

/// A group of documents that share the same clustering prefix.
///
/// The root contains all documents. Each successive tree level groups them by the next key in
/// their clustering path.
#[derive(Default)]
struct ClusterGroup {
    num_docs: usize,
    doc_ids: ClusterDocIds,
    children: FnvHashMap<u64, ClusterGroup>,
}

/// Maps signed `i64` bucket indices monotonically into `u64` (`i64::MIN -> 0`, `i64::MAX ->
/// u64::MAX`).
#[inline]
fn bias_i64_to_sortable_u64(val: i64) -> u64 {
    (val as u64) ^ (1u64 << 63)
}

impl DocIdClusterer {
    /// Builds a [`DocIdClusterer`] following the policy hierarchy in `config`.
    pub fn from_config(config: &DocsClusteringConfig) -> Self {
        let mut levels = SmallVec::with_capacity(config.policies.len());
        let mut leaf_timestamp_order = None;
        for policy in &config.policies {
            match policy {
                ClusteringPolicy::TimeBucket { time_bucket } => {
                    levels.push(LevelPolicy::TimeBucket {
                        interval_secs: time_bucket.interval,
                        order: time_bucket.order,
                    });
                    if time_bucket.sort_leaves_by_timestamp {
                        leaf_timestamp_order = Some(time_bucket.order);
                    }
                }
                ClusteringPolicy::Fingerprint { .. } => {
                    levels.push(LevelPolicy::Fingerprint);
                }
            }
        }
        Self {
            root: ClusterGroup::default(),
            unclustered_docs: ClusterDocIds::new(),
            levels,
            leaf_timestamp_order,
            doc_timestamps_ns: Vec::new(),
        }
    }

    pub fn push(&mut self, fingerprint_opt: Option<Fingerprint>, doc_id: DocId) {
        self.push_with_timestamp(fingerprint_opt, None, doc_id);
    }

    pub fn push_with_timestamp(
        &mut self,
        fingerprint_opt: Option<Fingerprint>,
        timestamp_opt: Option<DateTime>,
        doc_id: DocId,
    ) {
        if let Some(order) = self.leaf_timestamp_order {
            let missing_sentinel = match order {
                TimeBucketOrder::Asc => i64::MAX,
                TimeBucketOrder::Desc => i64::MIN,
            };
            let ts_ns = timestamp_opt
                .map(DateTime::into_timestamp_nanos)
                .unwrap_or(missing_sentinel);
            let slot = doc_id as usize;
            if slot == self.doc_timestamps_ns.len() {
                self.doc_timestamps_ns.push(ts_ns);
            } else {
                if slot >= self.doc_timestamps_ns.len() {
                    self.doc_timestamps_ns.resize(slot + 1, missing_sentinel);
                }
                self.doc_timestamps_ns[slot] = ts_ns;
            }
        }

        if self.levels.is_empty() {
            match fingerprint_opt {
                Some(fingerprint) => self.root.push(&fingerprint, doc_id),
                None => self.unclustered_docs.push(doc_id),
            }
            return;
        }

        let mut keys: SmallVec<[u64; 6]> = SmallVec::with_capacity(self.levels.len());
        let mut fp_iter = fingerprint_opt.as_deref().unwrap_or(&[]).iter().copied();
        for level in &self.levels {
            match *level {
                LevelPolicy::TimeBucket { interval_secs, .. } => {
                    let Some(timestamp) = timestamp_opt else {
                        self.unclustered_docs.push(doc_id);
                        return;
                    };
                    let bucket_idx = timestamp
                        .into_timestamp_secs()
                        .div_euclid(interval_secs.get() as i64);
                    keys.push(bias_i64_to_sortable_u64(bucket_idx));
                }
                LevelPolicy::Fingerprint => {
                    let Some(hash) = fp_iter.next() else {
                        self.unclustered_docs.push(doc_id);
                        return;
                    };
                    keys.push(hash);
                }
            }
        }
        self.root.push(&keys, doc_id);
    }

    pub fn into_doc_id_mapping(self) -> anyhow::Result<DocIdMapping> {
        let doc_ids = self.into_sorted_doc_ids();
        let doc_id_mapping = DocIdMapping::new_permutation(doc_ids)?;
        Ok(doc_id_mapping)
    }

    pub(crate) fn observe_cluster_group_sizes<const N: usize>(&self, labels: Labels<N>) {
        let h = histogram!(parent: DOCS_CLUSTER_GROUP_SIZE, labels: [labels]);
        self.root.for_each_leaf(&mut |cluster_group_doc_ids| {
            h.observe(cluster_group_doc_ids.len() as f64);
        });
    }

    fn into_sorted_doc_ids(self) -> Vec<DocId> {
        let mut doc_ids = Vec::with_capacity(self.root.num_docs + self.unclustered_docs.len());
        self.root.append_sorted_doc_ids(
            &self.levels,
            self.leaf_timestamp_order,
            &self.doc_timestamps_ns,
            &mut doc_ids,
        );
        doc_ids.extend_from_slice(&self.unclustered_docs);
        doc_ids
    }
}

impl ClusterGroup {
    fn push(&mut self, keys: &[u64], doc_id: DocId) {
        self.num_docs += 1;
        match keys.split_first() {
            Some((key, rest)) => {
                self.children.entry(*key).or_default().push(rest, doc_id);
            }
            None => self.doc_ids.push(doc_id),
        }
    }

    fn append_sorted_doc_ids(
        mut self,
        levels: &[LevelPolicy],
        leaf_timestamp_order: Option<TimeBucketOrder>,
        doc_timestamps_ns: &[i64],
        doc_ids: &mut Vec<DocId>,
    ) {
        sort_doc_ids_by_timestamp(&mut self.doc_ids, leaf_timestamp_order, doc_timestamps_ns);
        doc_ids.extend_from_slice(&self.doc_ids);
        if self.children.is_empty() {
            return;
        }
        let mut children: Vec<(u64, ClusterGroup)> = self.children.into_iter().collect();
        let next_levels = levels.get(1..).unwrap_or(&[]);
        match levels.first() {
            Some(LevelPolicy::TimeBucket {
                order: TimeBucketOrder::Asc,
                ..
            }) => {
                children.sort_unstable_by_key(|(key, _)| *key);
            }
            Some(LevelPolicy::TimeBucket {
                order: TimeBucketOrder::Desc,
                ..
            }) => {
                children.sort_unstable_by_key(|(key, _)| Reverse(*key));
            }
            Some(LevelPolicy::Fingerprint) | None => {
                // Larger groups are emitted first; break equal-size ties deterministically by key.
                children.sort_unstable_by_key(|(key, child)| (Reverse(child.num_docs), *key));
            }
        }

        // At the bottom fingerprint level (whose children are leaf template clusters), sibling
        // leaf clusters smaller than one 512-doc `BlockwiseLinear` block would create repeated
        // timestamp sawtooths if each tiny cluster reset from bucket-start to bucket-end. When
        // those sub-block tail clusters collectively hold at least 512 docs, emit all `>= 512`-doc
        // leaf clusters first (preserving full template locality) and pool the `< 512`-doc tail
        // under this parent in monotonic timestamp order.
        if next_levels.is_empty()
            && matches!(levels.first(), Some(LevelPolicy::Fingerprint))
            && leaf_timestamp_order.is_some()
        {
            let tail_num_docs: usize = children
                .iter()
                .filter(|(_, child)| child.num_docs < FAST_FIELD_LINEAR_BLOCK_DOCS)
                .map(|(_, child)| child.num_docs)
                .sum();
            if tail_num_docs >= FAST_FIELD_LINEAR_BLOCK_DOCS {
                let mut tail_doc_ids: Vec<DocId> = Vec::with_capacity(tail_num_docs);
                for (_, child) in children {
                    if child.num_docs >= FAST_FIELD_LINEAR_BLOCK_DOCS {
                        child.append_sorted_doc_ids(
                            next_levels,
                            leaf_timestamp_order,
                            doc_timestamps_ns,
                            doc_ids,
                        );
                    } else {
                        debug_assert!(child.children.is_empty());
                        tail_doc_ids.extend_from_slice(&child.doc_ids);
                    }
                }
                sort_doc_ids_by_timestamp(
                    &mut tail_doc_ids,
                    leaf_timestamp_order,
                    doc_timestamps_ns,
                );
                doc_ids.extend_from_slice(&tail_doc_ids);
                return;
            }
        }

        for (_, child) in children {
            child.append_sorted_doc_ids(
                next_levels,
                leaf_timestamp_order,
                doc_timestamps_ns,
                doc_ids,
            );
        }
    }

    fn for_each_leaf(&self, f: &mut impl FnMut(&[DocId])) {
        if !self.doc_ids.is_empty() {
            f(&self.doc_ids);
        }
        for child in self.children.values() {
            child.for_each_leaf(f);
        }
    }
}

fn sort_doc_ids_by_timestamp(
    doc_ids: &mut [DocId],
    leaf_timestamp_order: Option<TimeBucketOrder>,
    doc_timestamps_ns: &[i64],
) {
    if doc_ids.len() <= 1 {
        return;
    }
    let Some(order) = leaf_timestamp_order else {
        return;
    };
    match order {
        TimeBucketOrder::Asc => {
            doc_ids.sort_by_key(|&doc_id| doc_timestamps_ns[doc_id as usize]);
        }
        TimeBucketOrder::Desc => {
            doc_ids.sort_by_key(|&doc_id| Reverse(doc_timestamps_ns[doc_id as usize]));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{DocIdClusterer, Fingerprint};

    fn fingerprint<const N: usize>(hashes: [u64; N]) -> Fingerprint {
        Fingerprint::new(hashes)
    }

    #[test]
    fn emits_largest_schema_groups_first() {
        let mut clusterer = DocIdClusterer::default();
        clusterer.push(Some(fingerprint([1, 1])), 0);
        clusterer.push(Some(fingerprint([2, 1])), 1);
        clusterer.push(Some(fingerprint([1, 2])), 2);
        clusterer.push(Some(fingerprint([2, 1])), 3);
        clusterer.push(Some(fingerprint([1, 1])), 4);

        assert_eq!(clusterer.into_sorted_doc_ids(), [0, 4, 2, 1, 3]);
    }

    #[test]
    fn emits_largest_sort_groups_first_within_schema() {
        let mut clusterer = DocIdClusterer::default();
        clusterer.push(Some(fingerprint([1, 1])), 0);
        clusterer.push(Some(fingerprint([1, 2])), 1);
        clusterer.push(Some(fingerprint([1, 2])), 2);
        clusterer.push(Some(fingerprint([1, 1])), 3);
        clusterer.push(Some(fingerprint([1, 2])), 4);

        assert_eq!(clusterer.into_sorted_doc_ids(), [1, 2, 4, 0, 3]);
    }

    #[test]
    fn emits_largest_groups_first_with_one_fingerprint_level() {
        let mut clusterer = DocIdClusterer::default();
        clusterer.push(Some(fingerprint([1])), 0);
        clusterer.push(Some(fingerprint([2])), 1);
        clusterer.push(Some(fingerprint([1])), 2);
        clusterer.push(Some(fingerprint([3])), 3);
        clusterer.push(Some(fingerprint([3])), 4);
        clusterer.push(Some(fingerprint([3])), 5);

        assert_eq!(clusterer.into_sorted_doc_ids(), [3, 4, 5, 0, 2, 1]);
    }

    #[test]
    fn emits_largest_groups_first_at_each_fingerprint_level() {
        let mut clusterer = DocIdClusterer::default();
        clusterer.push(Some(fingerprint([1, 1, 1])), 0);
        clusterer.push(Some(fingerprint([1, 1, 2])), 1);
        clusterer.push(Some(fingerprint([1, 2, 1])), 2);
        clusterer.push(Some(fingerprint([1, 2, 1])), 3);
        clusterer.push(Some(fingerprint([2, 1, 1])), 4);
        clusterer.push(Some(fingerprint([1, 2, 2])), 5);
        clusterer.push(Some(fingerprint([1, 2, 1])), 6);
        clusterer.push(Some(fingerprint([1, 1, 1])), 7);

        assert_eq!(clusterer.into_sorted_doc_ids(), [2, 3, 6, 5, 0, 7, 1, 4]);
    }

    #[test]
    fn appends_unsorted_docs_in_insertion_order() {
        let mut clusterer = DocIdClusterer::default();
        clusterer.push(None, 0);
        clusterer.push(Some(fingerprint([1, 1])), 1);
        clusterer.push(None, 2);
        clusterer.push(Some(fingerprint([1, 1])), 3);
        clusterer.push(None, 4);

        assert_eq!(clusterer.into_sorted_doc_ids(), [1, 3, 0, 2, 4]);
    }

    #[test]
    fn preserves_order_when_all_docs_are_unsorted() {
        let mut clusterer = DocIdClusterer::default();
        clusterer.push(None, 0);
        clusterer.push(None, 1);
        clusterer.push(None, 2);

        assert_eq!(clusterer.into_sorted_doc_ids(), [0, 1, 2]);
    }

    #[test]
    fn preserves_split_doc_ids_across_batches() {
        let mut clusterer = DocIdClusterer::default();
        clusterer.push(Some(fingerprint([1, 1])), 0);
        clusterer.push(Some(fingerprint([2, 1])), 1);
        // Simulate a second batch appended to the same split: doc IDs must keep increasing.
        clusterer.push(Some(fingerprint([1, 1])), 2);
        clusterer.push(None, 3);

        assert_eq!(clusterer.into_sorted_doc_ids(), [0, 2, 1, 3]);
    }

    #[test]
    fn orders_time_buckets_chronologically_and_clusters_within_each_bucket() {
        let config: quickwit_config::DocsClusteringConfig =
            serde_json::from_value(serde_json::json!([
                {"time_bucket": {"interval": "60s", "order": "asc"}},
                {"fingerprint": [{"kind": "raw", "path": "service"}]}
            ]))
            .unwrap();
        let mut clusterer = DocIdClusterer::from_config(&config);

        // Minute 2 (120..180s): template 10 has 2 docs (timestamps 150s, 125s), template 20 has 1.
        clusterer.push_with_timestamp(
            Some(fingerprint([10])),
            Some(tantivy::DateTime::from_timestamp_secs(150)),
            0,
        );
        clusterer.push_with_timestamp(
            Some(fingerprint([20])),
            Some(tantivy::DateTime::from_timestamp_secs(140)),
            1,
        );
        clusterer.push_with_timestamp(
            Some(fingerprint([10])),
            Some(tantivy::DateTime::from_timestamp_secs(125)),
            2,
        );
        // Minute 1 (60..120s): template 20 has 2 docs (95s, 70s), template 10 has 1 doc (80s).
        clusterer.push_with_timestamp(
            Some(fingerprint([20])),
            Some(tantivy::DateTime::from_timestamp_secs(95)),
            3,
        );
        clusterer.push_with_timestamp(
            Some(fingerprint([10])),
            Some(tantivy::DateTime::from_timestamp_secs(80)),
            4,
        );
        clusterer.push_with_timestamp(
            Some(fingerprint([20])),
            Some(tantivy::DateTime::from_timestamp_secs(70)),
            5,
        );
        // Missing timestamp goes to unclustered tail.
        clusterer.push_with_timestamp(Some(fingerprint([10])), None, 6);

        // Minute 1 comes before Minute 2; within Minute 1, template 20 (size 2, sorted 70s -> 95s:
        // docs 5, 3) precedes template 10 (doc 4). Within Minute 2, template 10 (size 2, sorted
        // 125s -> 150s: docs 2, 0) precedes template 20 (doc 1). Unclustered doc 6 comes last.
        assert_eq!(clusterer.into_sorted_doc_ids(), [5, 3, 4, 2, 0, 1, 6]);
    }

    #[test]
    fn supports_descending_time_buckets_and_negative_timestamps() {
        let config: quickwit_config::DocsClusteringConfig =
            serde_json::from_value(serde_json::json!([
                {"time_bucket": {"interval": "10s", "order": "desc"}}
            ]))
            .unwrap();
        let mut clusterer = DocIdClusterer::from_config(&config);
        clusterer.push_with_timestamp(
            Some(fingerprint([])),
            Some(tantivy::DateTime::from_timestamp_secs(-15)),
            0,
        );
        clusterer.push_with_timestamp(
            Some(fingerprint([])),
            Some(tantivy::DateTime::from_timestamp_secs(5)),
            1,
        );
        clusterer.push_with_timestamp(
            Some(fingerprint([])),
            Some(tantivy::DateTime::from_timestamp_secs(8)),
            2,
        );
        clusterer.push_with_timestamp(
            Some(fingerprint([])),
            Some(tantivy::DateTime::from_timestamp_secs(-5)),
            3,
        );

        // Bucket [0..10) sorted desc -> docs 2 (8s), 1 (5s); then [-10..0) -> doc 3 (-5s);
        // then [-20..-10) -> doc 0 (-15s).
        assert_eq!(clusterer.into_sorted_doc_ids(), [2, 1, 3, 0]);
    }

    #[test]
    fn coalesces_sub_block_leaf_clusters_by_timestamp_when_tail_exceeds_512_docs() {
        let config: quickwit_config::DocsClusteringConfig =
            serde_json::from_value(serde_json::json!([
                {"time_bucket": {"interval": "60s"}},
                {"fingerprint": [{"kind": "raw", "path": "Body"}]}
            ]))
            .unwrap();
        let mut clusterer = DocIdClusterer::from_config(&config);
        let mut next_doc_id: u32 = 0;
        // One heavy template (>= 512 docs) with reverse timestamps 599..=0.
        for step in 0..600u32 {
            let ts = tantivy::DateTime::from_timestamp_millis((599 - step) as i64 * 50);
            clusterer.push_with_timestamp(Some(fingerprint([999])), Some(ts), next_doc_id);
            next_doc_id += 1;
        }
        // 600 single-doc rare templates (< 512 docs each, 600 >= 512 combined) with reverse
        // timestamps.
        for step in 0..600u32 {
            let ts = tantivy::DateTime::from_timestamp_millis((599 - step) as i64 * 50);
            clusterer.push_with_timestamp(
                Some(fingerprint([step as u64 + 1])),
                Some(ts),
                next_doc_id,
            );
            next_doc_id += 1;
        }

        let sorted = clusterer.into_sorted_doc_ids();
        assert_eq!(sorted.len(), 1_200);
        // First 600 docs belong to heavy template 999 in ascending timestamp order (599..=0).
        let expected_heavy: Vec<u32> = (0..600u32).rev().collect();
        assert_eq!(&sorted[..600], &expected_heavy[..]);
        // Remaining 600 rare-template docs are pooled and monotonically sorted (1199..=600).
        let expected_tail: Vec<u32> = (600..1_200u32).rev().collect();
        assert_eq!(&sorted[600..], &expected_tail[..]);
    }
}
