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

use std::time::Instant;

use quickwit_actors::{HEARTBEAT, Health, Supervisable};

/// A single supervision tick, including the actor names used in diagnostic logs.
#[derive(Default)]
pub(super) struct PipelineHealth<'a> {
    pub healthy: Vec<&'a str>,
    pub failed: Vec<&'a str>,
    pub succeeded: Vec<&'a str>,
}

impl<'a> PipelineHealth<'a> {
    pub fn check(next_progress_check: &mut Instant, actors: &[&'a dyn Supervisable]) -> Self {
        // Always check for exits. A progress check consumes each actor's progress flag,
        // so give every actor a full heartbeat between checks, even after a delayed tick.
        let now = Instant::now();
        let check_progress = now > *next_progress_check;
        if check_progress {
            *next_progress_check = now + *HEARTBEAT;
        }
        let mut report = Self::default();
        for actor in actors {
            match actor.check_health(check_progress) {
                Health::Healthy => report.healthy.push(actor.name()),
                Health::FailureOrUnhealthy => report.failed.push(actor.name()),
                Health::Success => report.succeeded.push(actor.name()),
            }
        }
        report
    }

    pub fn status(&self) -> Health {
        if !self.failed.is_empty() {
            Health::FailureOrUnhealthy
        } else if self.healthy.is_empty() {
            Health::Success
        } else {
            Health::Healthy
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_pipeline_health_precedence() {
        let mut report = PipelineHealth::default();
        report.succeeded.push("source");
        assert_eq!(report.status(), Health::Success);
        report.healthy.push("publisher");
        assert_eq!(report.status(), Health::Healthy);
        report.failed.push("indexer");
        assert_eq!(report.status(), Health::FailureOrUnhealthy);
        report.healthy.clear();
        assert_eq!(report.status(), Health::FailureOrUnhealthy);
    }
}
