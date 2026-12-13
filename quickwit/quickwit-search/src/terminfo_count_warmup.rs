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

//! `TermInfo`-only warmup and evaluation for count-only single-term and negated-single-term split
//! searches.
//!
//! When a split search only requires the total matched document count (no top-k hits, no fast-field
//! aggregations requiring document iteration, and no deleted documents in any segment), a query
//! consisting of a single positive [`TermQuery`] (or `AllQuery \ TermQuery`) can be answered
//! directly from `TermInfo::doc_freq` in the `.term` SSTable dictionary without downloading or
//! decoding `.idx` / `.pos` posting lists.

use futures::future::try_join_all;
use quickwit_doc_mapper::WarmupInfo;
use tantivy::index::SegmentId;
use tantivy::query::{AllQuery, BooleanQuery, EmptyQuery, Occur, Query, TermQuery};
use tantivy::{Searcher, Term};

/// Exact count formula for a query answerable purely from SSTable `TermInfo::doc_freq`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum TermInfoCountPlan {
    /// Query matches zero documents unconditionally.
    Zero,
    /// Query matches every document in the split (`AllQuery`).
    AllDocs,
    /// Query matches documents containing `term` (`sum(doc_freq)`).
    Positive(Term),
    /// Query matches documents NOT containing `term` (`sum(max_doc - doc_freq)`).
    ComplementOf(Term),
}

impl TermInfoCountPlan {
    /// Returns the single dictionary term probed by this plan, if any.
    pub(crate) fn term(&self) -> Option<&Term> {
        match self {
            Self::Zero | Self::AllDocs => None,
            Self::Positive(term) | Self::ComplementOf(term) => Some(term),
        }
    }
}

/// Inspects a compiled Tantivy [`Query`] to determine whether its exact match count across
/// `searcher` can be computed solely from `TermInfo::doc_freq` without reading `.idx` postings.
///
/// # Preconditions & Hidden Contracts
/// - The caller MUST only use this plan when the split response requires solely the total matched
///   document count (e.g. `QuickwitCollector::is_count_only()` or a metadata-bounded single-bucket
///   `DateHistogram` over all matched documents).
/// - Every segment in `searcher` must have `alive_bitset().is_none()`; if any segment has deleted
///   documents, `TermInfo::doc_freq` includes deleted docs and cannot substitute for postings
///   iteration, so this function returns `None`.
/// - `warmup_info` must not require fast fields, term ranges, automatons, full term dictionaries,
///   or field norms.
pub(crate) fn plan_terminfo_only_count(
    query: &dyn Query,
    searcher: &Searcher,
    warmup_info: &WarmupInfo,
) -> Option<TermInfoCountPlan> {
    if searcher
        .segment_readers()
        .iter()
        .any(|reader| reader.alive_bitset().is_some())
    {
        return None;
    }
    if !warmup_info.fast_fields.is_empty()
        || !warmup_info.term_ranges_grouped_by_field.is_empty()
        || !warmup_info.automatons_grouped_by_field.is_empty()
        || !warmup_info.term_dict_fields.is_empty()
        || warmup_info.field_norms
    {
        return None;
    }
    classify_query(query)
}

fn classify_query(query: &dyn Query) -> Option<TermInfoCountPlan> {
    if let Some(term_query) = query.downcast_ref::<TermQuery>() {
        return Some(TermInfoCountPlan::Positive(term_query.term().clone()));
    }
    if query.is::<AllQuery>() {
        return Some(TermInfoCountPlan::AllDocs);
    }
    if query.is::<EmptyQuery>() {
        return Some(TermInfoCountPlan::Zero);
    }
    let bool_query = query.downcast_ref::<BooleanQuery>()?;
    classify_boolean_query(bool_query)
}

fn classify_boolean_query(bool_query: &BooleanQuery) -> Option<TermInfoCountPlan> {
    let clauses = bool_query.clauses();
    if clauses.is_empty() {
        return Some(TermInfoCountPlan::Zero);
    }

    let mut num_must_all = 0usize;
    let mut must_terms: Vec<Term> = Vec::new();
    let mut should_terms: Vec<Term> = Vec::new();
    let mut must_not_terms: Vec<Term> = Vec::new();

    for (occur, subquery) in clauses {
        match occur {
            Occur::Must => {
                if subquery.is::<EmptyQuery>() {
                    return Some(TermInfoCountPlan::Zero);
                }
                if subquery.is::<AllQuery>() {
                    num_must_all += 1;
                } else {
                    let term_query = subquery.downcast_ref::<TermQuery>()?;
                    must_terms.push(term_query.term().clone());
                }
            }
            Occur::Should => {
                if subquery.is::<EmptyQuery>() {
                    continue;
                }
                let term_query = subquery.downcast_ref::<TermQuery>()?;
                should_terms.push(term_query.term().clone());
            }
            Occur::MustNot => {
                if subquery.is::<EmptyQuery>() {
                    continue;
                }
                if subquery.is::<AllQuery>() {
                    return Some(TermInfoCountPlan::Zero);
                }
                let term_query = subquery.downcast_ref::<TermQuery>()?;
                must_not_terms.push(term_query.term().clone());
            }
        }
    }

    let min_should = bool_query.get_minimum_number_should_match();
    if should_terms.len() < min_should {
        return Some(TermInfoCountPlan::Zero);
    }

    // Pure `AllQuery` (optionally with `MustNot(TermQuery)`).
    if must_terms.is_empty() && should_terms.is_empty() && min_should == 0 && num_must_all > 0 {
        return match must_not_terms.len() {
            0 => Some(TermInfoCountPlan::AllDocs),
            1 => Some(TermInfoCountPlan::ComplementOf(must_not_terms.pop()?)),
            _ => None,
        };
    }

    // Single positive `Must(TermQuery)` with no `Should` and no `MustNot`.
    if must_terms.len() == 1
        && should_terms.is_empty()
        && min_should == 0
        && must_not_terms.is_empty()
    {
        return Some(TermInfoCountPlan::Positive(must_terms.pop()?));
    }

    // Single `Should(TermQuery)` with `min_should <= 1`, no `Must`, and no `MustNot`.
    if num_must_all == 0
        && must_terms.is_empty()
        && should_terms.len() == 1
        && min_should <= 1
        && must_not_terms.is_empty()
    {
        return Some(TermInfoCountPlan::Positive(should_terms.pop()?));
    }

    None
}

///Outcome of executing a [`TermInfoCountPlan`] across a split's segments.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct TermInfoCountOutcome {
    pub(crate) matched_docs: u64,
    pub(crate) term_absent_in_split: bool,
}

/// Evaluates `plan` asynchronously by fetching only `TermInfo` from each segment's SSTable term
/// dictionary, skipping `.idx` and `.pos` downloads entirely.
pub(crate) async fn evaluate_terminfo_only_count(
    plan: &TermInfoCountPlan,
    searcher: &Searcher,
    known_absent_in_cache: bool,
    on_absent: &(dyn Fn(&Term, SegmentId) + Sync),
) -> crate::Result<TermInfoCountOutcome> {
    let total_docs: u64 = searcher
        .segment_readers()
        .iter()
        .map(|reader| reader.max_doc() as u64)
        .sum();

    match plan {
        TermInfoCountPlan::Zero => Ok(TermInfoCountOutcome {
            matched_docs: 0,
            term_absent_in_split: false,
        }),
        TermInfoCountPlan::AllDocs => Ok(TermInfoCountOutcome {
            matched_docs: total_docs,
            term_absent_in_split: false,
        }),
        TermInfoCountPlan::Positive(term) | TermInfoCountPlan::ComplementOf(term) => {
            if known_absent_in_cache {
                let matched_docs = match plan {
                    TermInfoCountPlan::Positive(_) => 0,
                    TermInfoCountPlan::ComplementOf(_) => total_docs,
                    _ => unreachable!(),
                };
                return Ok(TermInfoCountOutcome {
                    matched_docs,
                    term_absent_in_split: true,
                });
            }

            let is_single_segment = searcher.segment_readers().len() == 1;
            let mut segment_futures = Vec::with_capacity(searcher.segment_readers().len());
            for segment_reader in searcher.segment_readers() {
                let inv_idx = segment_reader.inverted_index(term.field())?.clone();
                let segment_id = segment_reader.segment_id();
                segment_futures.push(async move {
                    let term_info_opt = inv_idx
                        .terms()
                        .get_async(term.serialized_value_bytes())
                        .await?;
                    let (doc_freq, is_absent) = match term_info_opt {
                        Some(term_info) => (term_info.doc_freq as u64, false),
                        None => {
                            if is_single_segment {
                                on_absent(term, segment_id);
                            }
                            (0, true)
                        }
                    };
                    Ok::<(u64, bool), crate::SearchError>((doc_freq, is_absent))
                });
            }

            let segment_counts = try_join_all(segment_futures).await?;
            let sum_doc_freq: u64 = segment_counts.iter().map(|(freq, _)| *freq).sum();
            let all_absent = is_single_segment
                && segment_counts
                    .first()
                    .map(|(_, absent)| *absent)
                    .unwrap_or(false);
            let matched_docs = match plan {
                TermInfoCountPlan::Positive(_) => sum_doc_freq,
                TermInfoCountPlan::ComplementOf(_) => total_docs.saturating_sub(sum_doc_freq),
                _ => unreachable!(),
            };
            Ok(TermInfoCountOutcome {
                matched_docs,
                term_absent_in_split: all_absent,
            })
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use quickwit_directories::{CachingDirectory, DebugProxyDirectory};
    use quickwit_doc_mapper::WarmupInfo;
    use tantivy::directory::RamDirectory;
    use tantivy::query::{AllQuery, BooleanQuery, Occur, Query, TermQuery};
    use tantivy::schema::{IndexRecordOption, Schema, TEXT};
    use tantivy::{Index, ReloadPolicy, Term, doc};

    use super::*;

    #[tokio::test]
    async fn test_terminfo_only_count_skips_postings_file_for_positive_and_negated_terms() {
        let mut schema_builder = Schema::builder();
        let body = schema_builder.add_text_field("body", TEXT);
        let schema = schema_builder.build();
        let ram_dir = RamDirectory::create();
        {
            let index = Index::create(ram_dir.clone(), schema.clone(), Default::default()).unwrap();
            let mut writer = index.writer_with_num_threads(1, 15_000_000).unwrap();
            writer.add_document(doc!(body => "error timeout")).unwrap();
            writer.add_document(doc!(body => "error payment")).unwrap();
            writer.add_document(doc!(body => "healthy ok")).unwrap();
            writer.commit().unwrap();
        }

        let debug_dir = DebugProxyDirectory::wrap(ram_dir);
        let caching_dir = CachingDirectory::new_unbounded(Arc::new(debug_dir.clone()));
        let index = Index::open(caching_dir).unwrap();
        let searcher = index
            .reader_builder()
            .reload_policy(ReloadPolicy::Manual)
            .try_into()
            .unwrap()
            .searcher();
        let _ = debug_dir.drain_read_operations();

        let error_term = Term::from_field_text(body, "error");
        let missing_term = Term::from_field_text(body, "absent");
        let warmup_info = WarmupInfo::default();

        // 1. Positive present term ("error" -> 2 docs)
        let pos_query = TermQuery::new(error_term.clone(), IndexRecordOption::WithFreqs);
        let pos_plan = plan_terminfo_only_count(&pos_query, &searcher, &warmup_info).unwrap();
        let absent_calls = AtomicUsize::new(0);
        let pos_outcome = evaluate_terminfo_only_count(&pos_plan, &searcher, false, &|_, _| {
            absent_calls.fetch_add(1, Ordering::Relaxed);
        })
        .await
        .unwrap();
        assert_eq!(pos_outcome.matched_docs, 2);
        assert_eq!(pos_outcome.term_absent_in_split, false);
        assert_eq!(absent_calls.load(Ordering::Relaxed), 0);

        // 2. Complement of present term (NOT "error" -> 3 - 2 = 1 doc)
        let neg_query = BooleanQuery::from(vec![
            (Occur::Must, Box::new(AllQuery) as Box<dyn Query>),
            (
                Occur::MustNot,
                Box::new(TermQuery::new(error_term, IndexRecordOption::Basic)) as Box<dyn Query>,
            ),
        ]);
        let neg_plan = plan_terminfo_only_count(&neg_query, &searcher, &warmup_info).unwrap();
        let neg_outcome = evaluate_terminfo_only_count(&neg_plan, &searcher, false, &|_, _| {})
            .await
            .unwrap();
        assert_eq!(neg_outcome.matched_docs, 1);

        // 3. Positive absent term ("absent" -> 0 docs, records absence)
        let miss_query = TermQuery::new(missing_term, IndexRecordOption::Basic);
        let miss_plan = plan_terminfo_only_count(&miss_query, &searcher, &warmup_info).unwrap();
        let miss_outcome = evaluate_terminfo_only_count(&miss_plan, &searcher, false, &|_, _| {
            absent_calls.fetch_add(1, Ordering::Relaxed);
        })
        .await
        .unwrap();
        assert_eq!(miss_outcome.matched_docs, 0);
        assert_eq!(miss_outcome.term_absent_in_split, true);
        assert_eq!(absent_calls.load(Ordering::Relaxed), 1);

        // Verify zero `.pos` reads and zero `.idx` posting-list reads occurred across all three
        // evaluations (only the one-time 8-byte `total_num_tokens` header at offset 0 of `.idx`
        // when opening `InvertedIndexReader` without a `HotDirectory`).
        let mut idx_header_reads = 0usize;
        for op in debug_dir.drain_read_operations() {
            let ext = op.path.extension().and_then(|s| s.to_str()).unwrap_or("");
            if ext == "idx" {
                assert_eq!(
                    (op.offset, op.num_bytes),
                    (0, 8),
                    "TermInfo-only count must not read .idx posting lists (got {op:?})"
                );
                idx_header_reads += 1;
            }
            assert_ne!(
                ext, "pos",
                "TermInfo-only count must not read .pos positions"
            );
        }
        assert_eq!(idx_header_reads, 1);

        // Cross-check parity against Tantivy's full postings-backed BooleanQuery::count.
        assert_eq!(
            neg_outcome.matched_docs,
            neg_plan.matched_docs_check(&neg_query, &searcher)
        );
    }

    #[test]
    fn test_terminfo_only_count_rejects_segments_with_deletes() {
        let mut schema_builder = Schema::builder();
        let body = schema_builder.add_text_field("body", TEXT);
        let schema = schema_builder.build();
        let index = Index::create_in_ram(schema);
        {
            let mut writer = index.writer_with_num_threads(1, 15_000_000).unwrap();
            writer.add_document(doc!(body => "error")).unwrap();
            writer.add_document(doc!(body => "ok")).unwrap();
            writer.commit().unwrap();
            writer.delete_term(Term::from_field_text(body, "ok"));
            writer.commit().unwrap();
        }
        let searcher = index
            .reader_builder()
            .reload_policy(ReloadPolicy::Manual)
            .try_into()
            .unwrap()
            .searcher();
        let query = TermQuery::new(
            Term::from_field_text(body, "error"),
            IndexRecordOption::Basic,
        );
        assert!(plan_terminfo_only_count(&query, &searcher, &WarmupInfo::default()).is_none());
    }

    impl TermInfoCountPlan {
        fn matched_docs_check(&self, query: &dyn Query, searcher: &Searcher) -> u64 {
            query.count(searcher).unwrap() as u64
        }
    }
}
