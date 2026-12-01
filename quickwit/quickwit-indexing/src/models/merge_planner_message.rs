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

use quickwit_metastore::SplitMetadata;
use tantivy::TrackedObject;

use crate::merge_policy::MergeOperation;

#[derive(Clone, Debug)]
pub struct NewSplits {
    pub new_splits: Vec<SplitMetadata>,
}

/// Sent by `MergePublisher` back to `MergePlanner` after a merge finishes publishing.
///
/// Carrying `completed_merge` keeps `MergePlanner`'s `ongoing_merge_operations_inventory`
/// non-empty until the planner has recorded `new_splits` and planned any follow-up merges,
/// avoiding a race where the planner appears idle mid-handoff.
#[derive(Debug)]
pub(crate) struct MergeCompleted {
    pub new_splits: Vec<SplitMetadata>,
    pub completed_merge: TrackedObject<MergeOperation>,
}
