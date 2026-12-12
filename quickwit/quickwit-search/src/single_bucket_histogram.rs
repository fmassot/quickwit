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

//! Split-level single-bucket fast path for leaf `DateHistogram` aggregations on the index
//! timestamp field.
//!
//! When a split's `[timestamp_start, timestamp_end]` metadata falls completely within a single
//! `DateHistogram` bucket (or completely outside `hard_bounds`) and no sub-aggregations or hits
//! are requested, every matching document in the split contributes to that single known bucket.
//! We can therefore skip warming and scanning the split's `Timestamp` `.fast` column (~20 MB per
//! 10M-doc split) and evaluate the split via `Weight::count` (or directly from `split.num_docs`
//! before opening the split when `query_ast == QueryAst::MatchAll`).

use quickwit_proto::search::{LeafSearchResponse, SearchRequest, SplitIdAndFooterOffsets};
use quickwit_query::query_ast::QueryAst;
use tantivy::TantivyError;
use tantivy::aggregation::agg_req::AggregationVariants;
use tantivy::aggregation::bucket::DateHistogramAggregationReq;
use tantivy::aggregation::intermediate_agg_result::{
    IntermediateAggregationResult, IntermediateAggregationResults, IntermediateBucketResult,
    IntermediateHistogramBucketEntry,
};

use crate::QuickwitAggregations;

const NANOS_PER_MILLISECOND: i64 = 1_000_000;
const NANOS_PER_SECOND: i64 = 1_000_000_000;

#[derive(Clone, Debug, PartialEq)]
enum SplitBucketOutcome {
    /// Every document in the split lies strictly outside `hard_bounds`.
    OutOfBounds,
    /// Every document in the split maps to the single normalized nanosecond bucket `key_ns`.
    SingleBucket { key_ns: f64 },
}

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct SingleBucketDateHistogramPlan {
    outcomes: Vec<(String, SplitBucketOutcome)>,
}

impl SingleBucketDateHistogramPlan {
    /// Builds the `LeafSearchResponse` for `matched_count` matching documents in the split.
    ///
    /// Contract: intermediate histogram results MUST omit zero-count buckets so Tantivy's gap
    /// filling (`min_doc_count == 0`) derives its `[min, max]` span solely from non-empty buckets.
    pub(crate) fn build_leaf_response(
        &self,
        matched_count: u64,
    ) -> Result<LeafSearchResponse, TantivyError> {
        let mut intermediate_results = IntermediateAggregationResults::default();
        for (agg_name, outcome) in &self.outcomes {
            let buckets = match outcome {
                SplitBucketOutcome::SingleBucket { key_ns } if matched_count > 0 => {
                    vec![IntermediateHistogramBucketEntry {
                        key: *key_ns,
                        doc_count: matched_count,
                        sub_aggregation: IntermediateAggregationResults::default(),
                    }]
                }
                _ => Vec::new(),
            };
            intermediate_results.push(
                agg_name.clone(),
                IntermediateAggregationResult::Bucket(IntermediateBucketResult::Histogram {
                    is_date_agg: true,
                    buckets,
                }),
            )?;
        }
        let serialized = postcard::to_allocvec(&intermediate_results)
            .expect("IntermediateAggregationResults should be serializable");
        Ok(LeafSearchResponse {
            num_hits: matched_count,
            partial_hits: Vec::new(),
            failed_splits: Vec::new(),
            num_attempted_splits: 1,
            num_successful_splits: 1,
            intermediate_aggregation_result: Some(serialized),
            resource_stats: None,
        })
    }
}

/// Returns `true` when `query_ast` and `request` match every document in the split without
/// filtering (`QueryAst::MatchAll`, `max_hits == 0`, no residual time bounds or snippets).
pub(crate) fn is_unfiltered_match_all_for_split(
    query_ast: &QueryAst,
    request: &SearchRequest,
) -> bool {
    query_ast == &QueryAst::MatchAll
        && request.max_hits == 0
        && request.start_timestamp.is_none()
        && request.end_timestamp.is_none()
        && request.snippet_fields.is_empty()
        && request.scroll_ttl_secs.is_none()
        && request.search_after.is_none()
}

/// Attempts to prove from `split`'s second-granularity `[timestamp_start, timestamp_end]` bounds
/// that every requested aggregation is a valid leaf `DateHistogram` on `timestamp_field_name`
/// resolving to at most one bucket for `split`.
///
/// Safety preconditions:
/// - `doc_mapper.timestamp_field_name()` guarantees a single-valued fast `DateTime` field that
///   `DocProcessor::extract_timestamp` requires on every indexed document.
/// - Any invalid or unsupported request returns `None` so `make_collector_for_split` and Tantivy
///   raise their exact standard validation errors.
pub(crate) fn try_plan_single_bucket_date_histogram(
    search_request: &SearchRequest,
    split: &SplitIdAndFooterOffsets,
    timestamp_field_name: Option<&str>,
    bucket_limit: u32,
) -> Option<SingleBucketDateHistogramPlan> {
    let timestamp_field = timestamp_field_name?;
    if search_request.max_hits != 0
        || !search_request.snippet_fields.is_empty()
        || search_request.start_timestamp.is_some()
        || search_request.end_timestamp.is_some()
        || search_request.scroll_ttl_secs.is_some()
        || search_request.search_after.is_some()
    {
        return None;
    }
    if search_request
        .calculated_fields
        .iter()
        .any(|calc_field| calc_field.name == timestamp_field)
    {
        return None;
    }

    let ts_start_secs = split.timestamp_start?;
    let ts_end_secs = split.timestamp_end?;
    if ts_start_secs > ts_end_secs {
        return None;
    }
    // `timestamp_start` and `timestamp_end` are inclusive whole-second bounds (outward-rounded
    // from document timestamps), so every document timestamp `t_ns` in the split satisfies:
    // `ts_start_secs * 1e9 <= t_ns <= (ts_end_secs + 1) * 1e9 - 1`.
    let min_ns_i64 = ts_start_secs.checked_mul(NANOS_PER_SECOND)?;
    let max_ns_i64 = ts_end_secs
        .checked_add(1)?
        .checked_mul(NANOS_PER_SECOND)?
        .checked_sub(1)?;
    let min_ns = min_ns_i64 as f64;
    let max_ns = max_ns_i64 as f64;

    let agg_json = search_request.aggregation_request.as_deref()?;
    let Ok(QuickwitAggregations::TantivyAggregations(aggs)) = serde_json::from_str(agg_json) else {
        return None;
    };
    if aggs.is_empty() {
        return None;
    }

    let mut outcomes = Vec::with_capacity(aggs.len());
    let mut active_buckets = 0usize;
    for (agg_name, agg) in aggs.iter() {
        if !agg.sub_aggregation.is_empty() {
            return None;
        }
        let AggregationVariants::DateHistogram(date_hist) = &agg.agg else {
            return None;
        };
        let outcome = plan_single_date_histogram(date_hist, timestamp_field, min_ns, max_ns)?;
        if matches!(outcome, SplitBucketOutcome::SingleBucket { .. }) {
            active_buckets += 1;
        }
        outcomes.push((agg_name.clone(), outcome));
    }
    if active_buckets > bucket_limit as usize {
        return None;
    }
    Some(SingleBucketDateHistogramPlan { outcomes })
}

fn plan_single_date_histogram(
    date_hist: &DateHistogramAggregationReq,
    timestamp_field: &str,
    min_ns: f64,
    max_ns: f64,
) -> Option<SplitBucketOutcome> {
    if date_hist.field != timestamp_field {
        return None;
    }
    if date_hist.interval.is_some()
        || date_hist.calendar_interval.is_some()
        || date_hist.format.is_some()
    {
        return None;
    }
    let fixed_interval = date_hist.fixed_interval.as_deref()?;
    let interval_ms = parse_fixed_interval_ms(fixed_interval)?;
    if interval_ms <= 0 {
        return None;
    }
    let offset_ms = match date_hist.offset.as_deref() {
        Some(offset_str) => parse_offset_ms(offset_str)?,
        None => 0,
    };
    if date_hist.min_doc_count.unwrap_or(0) > 0 && date_hist.extended_bounds.is_some() {
        return None;
    }
    if let (Some(hard_bounds), Some(extended_bounds)) =
        (date_hist.hard_bounds, date_hist.extended_bounds)
    {
        if extended_bounds.min.is_nan()
            || extended_bounds.max.is_nan()
            || extended_bounds.min < hard_bounds.min
            || extended_bounds.max > hard_bounds.max
        {
            return None;
        }
    }

    let interval_ns = (interval_ms as f64) * (NANOS_PER_MILLISECOND as f64);
    let offset_ns = (offset_ms as f64) * (NANOS_PER_MILLISECOND as f64);

    if let Some(hard_bounds) = date_hist.hard_bounds {
        if hard_bounds.min.is_nan() || hard_bounds.max.is_nan() {
            return None;
        }
        let hard_min_ns = hard_bounds.min * (NANOS_PER_MILLISECOND as f64);
        let hard_max_ns = hard_bounds.max * (NANOS_PER_MILLISECOND as f64);
        if max_ns < hard_min_ns || min_ns > hard_max_ns {
            return Some(SplitBucketOutcome::OutOfBounds);
        }
        if min_ns < hard_min_ns || max_ns > hard_max_ns {
            // Split straddles `hard_bounds`; per-document filtering is required.
            return None;
        }
    }

    // Tantivy converts each `i64` nanosecond timestamp to `f64` and computes:
    // `pos = ((val - offset_ns) / interval_ns).floor() as i64`,
    // `key = (pos as f64) * interval_ns + offset_ns`.
    // Because `i64 -> f64` and `((x - offset_ns) / interval_ns).floor()` are monotonically
    // non-decreasing, `pos_min == pos_max` guarantees every timestamp in `[min_ns, max_ns]`
    // produces that exact same bucket position and key.
    let pos_min_f64 = ((min_ns - offset_ns) / interval_ns).floor();
    let pos_max_f64 = ((max_ns - offset_ns) / interval_ns).floor();
    if !pos_min_f64.is_finite()
        || !pos_max_f64.is_finite()
        || pos_min_f64 < (i64::MIN as f64)
        || pos_max_f64 >= (i64::MAX as f64)
    {
        return None;
    }
    let pos_min = pos_min_f64 as i64;
    let pos_max = pos_max_f64 as i64;
    if pos_min != pos_max {
        return None;
    }
    let key_ns = (pos_min as f64) * interval_ns + offset_ns;
    Some(SplitBucketOutcome::SingleBucket { key_ns })
}

fn parse_offset_ms(input: &str) -> Option<i64> {
    let first = *input.as_bytes().first()?;
    if first == b'-' {
        parse_fixed_interval_ms(&input[1..]).and_then(i64::checked_neg)
    } else if first == b'+' {
        parse_fixed_interval_ms(&input[1..])
    } else {
        parse_fixed_interval_ms(input)
    }
}

fn parse_fixed_interval_ms(input: &str) -> Option<i64> {
    let split_pos = input
        .as_bytes()
        .iter()
        .take_while(|byte| byte.is_ascii_digit())
        .count();
    let (number_str, unit) = input.split_at(split_pos);
    if number_str.is_empty() || unit.is_empty() {
        return None;
    }
    let number: i64 = number_str.parse().ok()?;
    let unit_ms: i64 = match unit {
        "ms" | "milliseconds" => 1,
        "s" | "seconds" => 1_000,
        "m" | "minutes" => 60_000,
        "h" | "hours" => 3_600_000,
        "d" | "days" => 86_400_000,
        _ => return None,
    };
    let val_ms = number.checked_mul(unit_ms)?;
    // Match Tantivy's nanosecond overflow validation.
    let _ = val_ms.checked_mul(NANOS_PER_MILLISECOND)?;
    Some(val_ms)
}

#[cfg(test)]
mod tests {
    use quickwit_proto::search::{CalculatedField, SearchRequest, SplitIdAndFooterOffsets};
    use tantivy::aggregation::AggregationLimitsGuard;
    use tantivy::aggregation::agg_req::Aggregations;
    use tantivy::aggregation::intermediate_agg_result::IntermediateAggregationResults;

    use super::{SplitBucketOutcome, try_plan_single_bucket_date_histogram};

    fn make_split(start_secs: i64, end_secs: i64, num_docs: u64) -> SplitIdAndFooterOffsets {
        SplitIdAndFooterOffsets {
            split_id: "split-1".to_string(),
            split_footer_start: 0,
            split_footer_end: 100,
            timestamp_start: Some(start_secs),
            timestamp_end: Some(end_secs),
            num_docs,
            is_mature: true,
        }
    }

    fn make_req(agg_json: &str) -> SearchRequest {
        SearchRequest {
            index_id_patterns: vec!["otel_logs".to_string()],
            query_ast: r#"{"type":"match_all"}"#.to_string(),
            max_hits: 0,
            aggregation_request: Some(agg_json.to_string()),
            ..Default::default()
        }
    }

    #[test]
    fn test_single_bucket_vs_straddling_split() {
        let agg = r#"{"by_minute":{"date_histogram":{"field":"Timestamp","fixed_interval":"60s","min_doc_count":1}}}"#;
        let req = make_req(agg);

        // 1700000040..=1700000098 lies completely within [1700000040, 1700000100) (minute
        // 28333334).
        let single_split = make_split(1_700_000_040, 1_700_000_098, 500);
        let plan =
            try_plan_single_bucket_date_histogram(&req, &single_split, Some("Timestamp"), 65_000)
                .expect("split inside one 60s bucket must plan");
        assert_eq!(
            plan.outcomes,
            vec![(
                "by_minute".to_string(),
                SplitBucketOutcome::SingleBucket {
                    key_ns: 1_700_000_040.0 * 1_000_000_000.0
                }
            )]
        );

        // 1700000040..=1700000105 crosses the 1700000100 minute boundary -> must fall back.
        let straddling_split = make_split(1_700_000_040, 1_700_000_105, 500);
        assert!(
            try_plan_single_bucket_date_histogram(
                &req,
                &straddling_split,
                Some("Timestamp"),
                65_000
            )
            .is_none()
        );
    }

    #[test]
    fn test_zero_count_omits_bucket_and_merges_identically_with_tantivy() {
        let agg_json =
            r#"{"by_minute":{"date_histogram":{"field":"Timestamp","fixed_interval":"60s"}}}"#;
        let req = make_req(agg_json);
        let split_a = make_split(1_700_000_040, 1_700_000_055, 100);
        let split_b = make_split(1_700_000_160, 1_700_000_175, 200);
        let split_empty = make_split(1_700_000_400, 1_700_000_410, 300);

        let plan_a =
            try_plan_single_bucket_date_histogram(&req, &split_a, Some("Timestamp"), 65_000)
                .unwrap();
        let plan_b =
            try_plan_single_bucket_date_histogram(&req, &split_b, Some("Timestamp"), 65_000)
                .unwrap();
        let plan_empty =
            try_plan_single_bucket_date_histogram(&req, &split_empty, Some("Timestamp"), 65_000)
                .unwrap();

        let mut merged: IntermediateAggregationResults = postcard::from_bytes(
            plan_a
                .build_leaf_response(12)
                .unwrap()
                .intermediate_aggregation_result
                .as_deref()
                .unwrap(),
        )
        .unwrap();
        let res_b: IntermediateAggregationResults = postcard::from_bytes(
            plan_b
                .build_leaf_response(7)
                .unwrap()
                .intermediate_aggregation_result
                .as_deref()
                .unwrap(),
        )
        .unwrap();
        let res_empty: IntermediateAggregationResults = postcard::from_bytes(
            plan_empty
                .build_leaf_response(0)
                .unwrap()
                .intermediate_aggregation_result
                .as_deref()
                .unwrap(),
        )
        .unwrap();
        merged.merge_fruits(res_b).unwrap();
        merged.merge_fruits(res_empty).unwrap();

        let tantivy_aggs: Aggregations = serde_json::from_str(agg_json).unwrap();
        let final_json = serde_json::to_value(
            merged
                .into_final_result(tantivy_aggs, AggregationLimitsGuard::default())
                .unwrap(),
        )
        .unwrap();
        // Minute 040 (12), gap minute 100 (0), minute 160 (7); empty split at 400 did NOT extend
        // the gap-filled range!
        let buckets = final_json["by_minute"]["buckets"].as_array().unwrap();
        assert_eq!(buckets.len(), 3);
        assert_eq!(buckets[0]["doc_count"], 12);
        assert_eq!(buckets[1]["doc_count"], 0);
        assert_eq!(buckets[2]["doc_count"], 7);
    }

    #[test]
    fn test_hard_bounds_offset_sub_aggs_and_shadowed_calc_field() {
        // Unshifted 60s grid has a boundary at 1_700_000_100 (`28_333_335 * 60`), so
        // `1_700_000_060..=1_700_000_110` straddles two buckets without offset, whereas
        // `offset = "+15s"` shifts the bucket to `[1_700_000_055, 1_700_000_115)`.
        let unshifted_agg =
            r#"{"by_minute":{"date_histogram":{"field":"Timestamp","fixed_interval":"60s"}}}"#;
        let offset_agg = r#"{"by_minute":{"date_histogram":{"field":"Timestamp","fixed_interval":"60s","offset":"+15s"}}}"#;
        let offset_req = make_req(offset_agg);
        let split = make_split(1_700_000_060, 1_700_000_110, 50);
        assert!(
            try_plan_single_bucket_date_histogram(
                &make_req(unshifted_agg),
                &split,
                Some("Timestamp"),
                65_000
            )
            .is_none()
        );
        assert!(
            try_plan_single_bucket_date_histogram(&offset_req, &split, Some("Timestamp"), 65_000)
                .is_some()
        );

        // Out-of-bounds `hard_bounds` plans as `OutOfBounds` and produces zero buckets even if
        // `matched_count > 0`.
        let oob_agg = r#"{"by_minute":{"date_histogram":{"field":"Timestamp","fixed_interval":"60s","hard_bounds":{"min":1700000200000,"max":1700000300000}}}}"#;
        let oob_plan = try_plan_single_bucket_date_histogram(
            &make_req(oob_agg),
            &split,
            Some("Timestamp"),
            65_000,
        )
        .unwrap();
        assert_eq!(
            oob_plan.outcomes,
            vec![("by_minute".to_string(), SplitBucketOutcome::OutOfBounds)]
        );

        // Sub-aggregations and calculated fields shadowing `Timestamp` must fall back.
        let sub_agg = r#"{"by_minute":{"date_histogram":{"field":"Timestamp","fixed_interval":"60s"},"aggs":{"c":{"value_count":{"field":"Timestamp"}}}}}"#;
        assert!(
            try_plan_single_bucket_date_histogram(
                &make_req(sub_agg),
                &split,
                Some("Timestamp"),
                65_000
            )
            .is_none()
        );

        let mut shadowed_req = make_req(offset_agg);
        shadowed_req.calculated_fields.push(CalculatedField {
            name: "Timestamp".to_string(),
            expression: "{}".to_string(),
        });
        assert!(
            try_plan_single_bucket_date_histogram(&shadowed_req, &split, Some("Timestamp"), 65_000)
                .is_none()
        );
    }
}
