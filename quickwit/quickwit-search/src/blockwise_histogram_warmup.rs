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

//! Selective fast-field warmup for leaf `DateHistogram` aggregations over `BlockwiseLinear`
//! columns.
//!
//! When a fast field is encoded with Tantivy's 512-doc `BlockwiseLinear` codec and is consumed
//! exclusively by top-level leaf `DateHistogram` aggregations (no hit sorting, no query fast-field
//! predicates, no calculated fields, and no sub-aggregations), `SegmentHistogramCollector` counts
//! uniform-bucket 512-doc blocks directly from the per-block `(Line, bit_width)` footer without
//! unpacking per-document values. Only blocks whose `[min_bound, max_bound]` straddle a histogram
//! bucket boundary (or `hard_bounds` boundary) need their bitpacked payloads warmed into the
//! split's ephemeral [`ByteRangeCache`].

use std::collections::{HashMap, HashSet};
use std::ops::Range;

use futures::future::try_join_all;
use quickwit_doc_mapper::FastFieldWarmupInfo;
use quickwit_proto::search::SearchRequest;
use tantivy::HasLen;
use tantivy::aggregation::agg_req::{AggregationVariants, get_fast_field_names};
use tantivy::aggregation::bucket::DateHistogramAggregationReq;
use tantivy::fastfield::FastFieldReaders;

use crate::QuickwitAggregations;
use crate::collector::QuickwitCollector;

/// Adjacent straddling block byte ranges separated by at most one 4 KiB OS page are merged into a
/// single read so contiguous pages do not emit separate storage GETs.
const COALESCE_MAX_GAP_BYTES: usize = 4 * 1024;

/// Hard cap on the number of selective block-payload read requests emitted for a single fast-field
/// column, keeping per-split storage GET counts safely below
/// `DEFAULT_SPLIT_SEARCH_MAX_NUM_STORAGE_REQUESTS` (`200`).
const MAX_SELECTIVE_BLOCK_RANGES: usize = 160;

/// Identifies physical fast fields in `collector` whose ONLY consumer across the split search is
/// one or more top-level leaf [`DateHistogramAggregationReq`]s without sub-aggregations.
///
/// # Preconditions & Hidden Contracts
/// - `query_fast_fields` MUST be the `WarmupInfo::fast_fields` produced by
///   `DocMapper::query_and_ast` *before* `collector.warmup_info()` is merged into it. Any field (or
///   dot-prefix overlapping JSON parent/subpath) used by the query itself may be opened eagerly
///   during query evaluation and must receive full-column warmup.
/// - `search_request` must request zero hits (`max_hits == 0`, `start_offset == 0`,
///   `sort_fields.is_empty()`), and `search_request.calculated_fields` /
///   `collector.agg_context_params.value_sources` must be empty so no calculated field shadows or
///   reads a physical fast field.
/// - Any fast field referenced by a non-`DateHistogram` aggregation or by a `DateHistogram` with
///   non-empty `sub_aggregation` is excluded (including dot-prefix overlapping paths), because
///   sub-aggregations require per-document bucket IDs.
pub(crate) fn collect_date_histogram_only_fast_fields(
    search_request: &SearchRequest,
    collector: &QuickwitCollector,
    query_fast_fields: &HashSet<FastFieldWarmupInfo>,
) -> HashMap<String, Vec<DateHistogramAggregationReq>> {
    if search_request.max_hits != 0
        || search_request.start_offset != 0
        || !search_request.sort_fields.is_empty()
        || !search_request.calculated_fields.is_empty()
        || !collector.agg_context_params.value_sources.is_empty()
    {
        return HashMap::new();
    }
    let Some(QuickwitAggregations::TantivyAggregations(aggregations)) = &collector.aggregation
    else {
        return HashMap::new();
    };

    let mut eligible_by_field: HashMap<String, Vec<DateHistogramAggregationReq>> = HashMap::new();
    let mut ineligible_fields: Vec<String> = Vec::new();

    for aggregation in aggregations.values() {
        if let AggregationVariants::DateHistogram(date_histogram_req) = &aggregation.agg
            && aggregation.sub_aggregation.is_empty()
        {
            eligible_by_field
                .entry(date_histogram_req.field.clone())
                .or_default()
                .push(date_histogram_req.clone());
        } else {
            for field_name in aggregation.agg.get_fast_field_names() {
                ineligible_fields.push(field_name.to_string());
            }
            ineligible_fields.extend(get_fast_field_names(&aggregation.sub_aggregation));
        }
    }

    eligible_by_field.retain(|field_name, _| {
        let overlaps_ineligible = ineligible_fields
            .iter()
            .any(|ineligible| field_paths_overlap(field_name, ineligible));
        if overlaps_ineligible {
            return false;
        }
        let overlaps_query = query_fast_fields
            .iter()
            .any(|query_field| field_paths_overlap(field_name, &query_field.name));
        !overlaps_query
    });

    eligible_by_field
}

/// Warms up only the header, block-metadata footer, and boundary-straddling 512-doc block slices
/// of `fast_field` required by `date_histogram_reqs`.
///
/// Falls back to warming the entire column slice whenever:
/// - `fast_field.with_subfields` is true or `fast_field` maps to more than one dynamic column,
/// - the column is `< 64 KiB`, is not `ColumnIndex::Full`, or is not `BlockwiseLinear` (so
///   `inspect_full_blockwise_linear_async` returns `Ok(None)`), or
/// - the coalesced straddling block slices cover at least half of the column.
pub(crate) async fn warm_up_fastfield_for_date_histograms(
    fast_field_reader: &FastFieldReaders,
    fast_field: &FastFieldWarmupInfo,
    date_histogram_reqs: &[DateHistogramAggregationReq],
) -> crate::Result<()> {
    debug_assert!(
        !fast_field.with_subfields,
        "subfield warmup must use full covering-slice warmup"
    );
    let columns = fast_field_reader
        .list_dynamic_column_handles(&fast_field.name)
        .await?;
    if columns.is_empty() {
        return Ok(());
    }
    if columns.len() != 1 {
        for column in &columns {
            column.file_slice().read_bytes_async().await?;
        }
        return Ok(());
    }

    let column_handle = &columns[0];
    let column_slice = column_handle.file_slice();
    let column_len = column_slice.len();
    let Some(column_meta) = column_handle.inspect_full_blockwise_linear_async().await? else {
        column_slice.read_bytes_async().await?;
        return Ok(());
    };

    let mut raw_ranges: Vec<Range<usize>> = Vec::new();
    for block_idx in 0..column_meta.num_blocks() {
        let block_needs_values = date_histogram_reqs.iter().any(|req| {
            req.block_needs_per_doc_values(&column_meta, block_idx)
                .unwrap_or(true)
        });
        if block_needs_values {
            let byte_range = column_meta.block_byte_range_in_column(block_idx);
            if !byte_range.is_empty() {
                raw_ranges.push(byte_range);
            }
        }
    }

    if raw_ranges.is_empty() {
        return Ok(());
    }

    let coalesced_ranges = coalesce_ranges_with_cap(
        &raw_ranges,
        COALESCE_MAX_GAP_BYTES,
        MAX_SELECTIVE_BLOCK_RANGES,
    );
    let total_coalesced_bytes: usize = coalesced_ranges.iter().map(Range::len).sum();
    if total_coalesced_bytes >= (column_len * 3) / 4 {
        column_slice.read_bytes_async().await?;
        return Ok(());
    }

    let read_futures = coalesced_ranges
        .into_iter()
        .map(|byte_range| column_slice.read_bytes_slice_async(byte_range));
    try_join_all(read_futures).await?;
    Ok(())
}

fn field_paths_overlap(left: &str, right: &str) -> bool {
    if left == right {
        return true;
    }
    if let Some(suffix) = left.strip_prefix(right)
        && suffix.starts_with('.')
    {
        return true;
    }
    if let Some(suffix) = right.strip_prefix(left)
        && suffix.starts_with('.')
    {
        return true;
    }
    false
}

/// Coalesces sorted non-decreasing byte ranges separated by at most `max_gap_bytes`, then raises
/// the gap threshold if needed so the returned range list has at most `max_ranges` entries.
fn coalesce_ranges_with_cap(
    raw_ranges: &[Range<usize>],
    max_gap_bytes: usize,
    max_ranges: usize,
) -> Vec<Range<usize>> {
    let initial = coalesce_sorted_ranges(raw_ranges, max_gap_bytes);
    if initial.len() <= max_ranges || max_ranges == 0 {
        return initial;
    }
    let mut gaps: Vec<usize> = initial
        .windows(2)
        .map(|pair| pair[1].start.saturating_sub(pair[0].end))
        .collect();
    gaps.sort_unstable();
    let num_gaps_to_merge = initial.len() - max_ranges;
    let capped_gap = gaps[num_gaps_to_merge - 1];
    coalesce_sorted_ranges(&initial, capped_gap)
}

fn coalesce_sorted_ranges(ranges: &[Range<usize>], max_gap_bytes: usize) -> Vec<Range<usize>> {
    let mut merged: Vec<Range<usize>> = Vec::new();
    for range in ranges {
        if let Some(previous) = merged.last_mut()
            && range.start <= previous.end.saturating_add(max_gap_bytes)
        {
            previous.end = previous.end.max(range.end);
        } else {
            merged.push(range.clone());
        }
    }
    merged
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;
    use std::sync::Arc;

    use quickwit_directories::{CachingDirectory, DebugProxyDirectory};
    use quickwit_doc_mapper::FastFieldWarmupInfo;
    use quickwit_proto::search::{SearchRequest, SortField};
    use quickwit_proto::types::SplitId;
    use quickwit_storage::ByteRangeCache;
    use tantivy::aggregation::agg_req::Aggregations;
    use tantivy::aggregation::agg_result::AggregationResults;
    use tantivy::aggregation::{AggContextParams, AggregationCollector, AggregationLimitsGuard};
    use tantivy::directory::RamDirectory;
    use tantivy::query::AllQuery;
    use tantivy::schema::{DateOptions, DateTimePrecision, FAST, Schema, TEXT};
    use tantivy::tokenizer::TokenizerManager;
    use tantivy::{DateTime, Index, IndexWriter, ReloadPolicy, TantivyDocument};

    use super::*;
    use crate::collector::make_collector_for_split;

    fn make_test_collector(search_request: &SearchRequest) -> QuickwitCollector {
        let agg_params =
            AggContextParams::new(AggregationLimitsGuard::default(), TokenizerManager::new());
        make_collector_for_split(SplitId::from("test-split"), search_request, agg_params).unwrap()
    }

    #[test]
    fn test_collect_date_histogram_only_fast_fields_eligibility() {
        let pure_hist_req = SearchRequest {
            aggregation_request: Some(
                r#"{"per_min":{"date_histogram":{"field":"Timestamp","fixed_interval":"60s"}}}"#
                    .to_string(),
            ),
            ..Default::default()
        };
        let collector = make_test_collector(&pure_hist_req);
        let eligible =
            collect_date_histogram_only_fast_fields(&pure_hist_req, &collector, &HashSet::new());
        assert_eq!(eligible.len(), 1);
        assert_eq!(eligible["Timestamp"].len(), 1);

        // Query also reading `Timestamp` disqualifies selective warmup.
        let query_ff = HashSet::from([FastFieldWarmupInfo {
            name: "Timestamp".to_string(),
            with_subfields: false,
        }]);
        assert!(
            collect_date_histogram_only_fast_fields(&pure_hist_req, &collector, &query_ff)
                .is_empty()
        );

        // Hit collection or sort disqualifies selective warmup.
        let hits_req = SearchRequest {
            max_hits: 10,
            sort_fields: vec![SortField {
                field_name: "Timestamp".to_string(),
                ..Default::default()
            }],
            ..pure_hist_req.clone()
        };
        let hits_collector = make_test_collector(&hits_req);
        assert!(
            collect_date_histogram_only_fast_fields(&hits_req, &hits_collector, &HashSet::new())
                .is_empty()
        );

        // Sub-aggregation disqualifies `Timestamp` because per-doc bucket IDs are required.
        let nested_req = SearchRequest {
            aggregation_request: Some(
                r#"{
                    "per_min": {
                        "date_histogram": {"field": "Timestamp", "fixed_interval": "60s"},
                        "aggs": {"avg_sev": {"avg": {"field": "SeverityNumber"}}}
                    }
                }"#
                .to_string(),
            ),
            ..Default::default()
        };
        let nested_collector = make_test_collector(&nested_req);
        assert!(
            collect_date_histogram_only_fast_fields(
                &nested_req,
                &nested_collector,
                &HashSet::new()
            )
            .is_empty()
        );
    }

    #[tokio::test]
    async fn test_selective_blockwise_date_histogram_warmup_skips_uniform_blocks() {
        let mut schema_builder = Schema::builder();
        let date_opts = DateOptions::from(FAST)
            .set_fast()
            .set_precision(DateTimePrecision::Nanoseconds);
        let ts_field = schema_builder.add_date_field("Timestamp", date_opts);
        let body_field = schema_builder.add_text_field("Body", TEXT);
        let schema = schema_builder.build();

        let ram_dir = RamDirectory::create();
        let index = Index::create(ram_dir.clone(), schema.clone(), Default::default()).unwrap();
        let mut writer: IndexWriter = index.writer_with_num_threads(1, 50_000_000).unwrap();

        // Write 80,000 docs monotonically spanning 5 minutes (300s) with small pseudo-random jitter
        // so residuals require ~14 bits/doc (~140 KiB > 64 KiB lazy BlockwiseLinear threshold) and
        // only ~4 out of 157 512-doc blocks straddle a 60s minute boundary.
        let base_ns: i64 = 1_700_000_040_000_000_000;
        let num_docs: u64 = 80_000;
        for doc_idx in 0..num_docs {
            let linear_ns = (doc_idx * 300_000_000_000) / num_docs;
            let jitter_ns = ((doc_idx.wrapping_mul(2_654_435_761)) % 10_000) as i64;
            let ts_ns = base_ns + linear_ns as i64 + jitter_ns;
            let mut doc = TantivyDocument::new();
            doc.add_date(ts_field, DateTime::from_timestamp_nanos(ts_ns));
            doc.add_text(body_field, "info");
            writer.add_document(doc).unwrap();
        }
        writer.commit().unwrap();

        let agg_json =
            r#"{"per_min":{"date_histogram":{"field":"Timestamp","fixed_interval":"60s"}}}"#;
        let aggs: Aggregations = serde_json::from_str(agg_json).unwrap();

        // Reference result over unadorned RamDirectory.
        let ref_searcher = index
            .reader_builder()
            .reload_policy(ReloadPolicy::Manual)
            .try_into()
            .unwrap()
            .searcher();
        let expected_res: AggregationResults = ref_searcher
            .search(
                &AllQuery,
                &AggregationCollector::from_aggs(aggs.clone(), Default::default()),
            )
            .unwrap();

        // Open through DebugProxyDirectory + CachingDirectory to verify:
        // 1. Selective warmup downloads < 25% of the Timestamp fast-field column.
        // 2. Synchronous `Searcher::search` performs ZERO uncached underlying `.fast` reads.
        let debug_dir = DebugProxyDirectory::wrap(ram_dir);
        let byte_range_cache = ByteRangeCache::with_infinite_capacity();
        let caching_dir =
            CachingDirectory::new(Arc::new(debug_dir.clone()), byte_range_cache.clone());
        let cached_index = Index::open(caching_dir).unwrap();
        let searcher = cached_index
            .reader_builder()
            .reload_policy(ReloadPolicy::Manual)
            .try_into()
            .unwrap()
            .searcher();
        assert_eq!(searcher.segment_readers().len(), 1);

        let fast_fields = searcher.segment_reader(0).fast_fields();
        let handles = fast_fields
            .list_dynamic_column_handles("Timestamp")
            .await
            .unwrap();
        assert_eq!(handles.len(), 1);
        let column_len = handles[0].file_slice().len() as u64;
        assert!(
            column_len >= 64 * 1024,
            "expected Timestamp column >= 64 KiB, got {column_len}"
        );

        let cache_before = byte_range_cache.get_num_bytes();
        let req = match &aggs["per_min"].agg {
            AggregationVariants::DateHistogram(req) => req.clone(),
            _ => unreachable!(),
        };
        let ff_info = FastFieldWarmupInfo {
            name: "Timestamp".to_string(),
            with_subfields: false,
        };
        warm_up_fastfield_for_date_histograms(fast_fields, &ff_info, &[req])
            .await
            .unwrap();
        let warmed_bytes = byte_range_cache.get_num_bytes() - cache_before;
        assert!(
            warmed_bytes < column_len / 4,
            "expected selective warmup ({warmed_bytes} B) < 25% of column ({column_len} B)"
        );

        // Drain all warmup read operations; synchronous search must trigger ZERO `.fast` reads.
        let _ = debug_dir.drain_read_operations();
        let actual_res: AggregationResults = searcher
            .search(
                &AllQuery,
                &AggregationCollector::from_aggs(aggs, Default::default()),
            )
            .unwrap();
        let post_warmup_fast_reads = debug_dir
            .drain_read_operations()
            .into_iter()
            .filter(|op| op.path.to_string_lossy().ends_with(".fast"))
            .count();
        assert_eq!(
            post_warmup_fast_reads, 0,
            "synchronous Searcher::search must not issue uncached .fast reads"
        );
        assert_eq!(
            serde_json::to_value(&actual_res).unwrap(),
            serde_json::to_value(&expected_res).unwrap()
        );
    }
}
