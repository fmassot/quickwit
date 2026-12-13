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

use std::sync::Arc;

use anyhow::Context;
pub use prefix::{AutomatonQuery, JsonPathPrefix, RejectAsciiUppercase, SharedAutomaton};
use serde::{Deserialize, Serialize};
use tantivy::Term;
use tantivy::schema::{Field, FieldType, JsonObjectOptions, Schema as TantivySchema};

use super::{AsciiLiteralDfa, BuildTantivyAst, BuildTantivyAstContext, QueryAst};
use crate::query_ast::TantivyQueryAst;
use crate::tokenizers::TokenizerManager;
use crate::{InvalidQuery, find_field_or_hit_dynamic};

/// Result of resolving a `RegexQuery` against a schema.
/// When a `TokenizerManager` is provided during resolution, the regex is
/// automatically made case-insensitive if the field's tokenizer lowercases.
pub struct ResolvedRegex {
    pub field: Field,
    pub json_path: Option<Vec<u8>>,
    pub regex: String,
}

/// Returns true if the regex already contains a case-insensitive flag `i`
/// inside a leading `(?...)` group. Handles combined flags like `(?is)`,
/// `(?mi)`, etc.
fn regex_has_case_insensitive_flag(regex: &str) -> bool {
    let Some(rest) = regex.strip_prefix("(?") else {
        return false;
    };
    let Some(flags_end) = rest.find(')') else {
        return false;
    };
    rest[..flags_end].contains('i')
}

/// Returns the bytes that start, in the term dictionary of the JSON field `field`, every string
/// term indexed under `json_path`.
pub(crate) fn json_str_term_prefix(
    field: Field,
    json_path: &str,
    json_options: &JsonObjectOptions,
) -> Vec<u8> {
    let mut term_for_path =
        Term::from_field_json_path(field, json_path, json_options.is_expand_dots_enabled());
    term_for_path.append_type_and_str("");
    let value = term_for_path.value();
    // We skip the 1st byte which is a marker to tell this is json.
    // This isn't present in the dictionary.
    value.as_serialized()[1..].to_owned()
}

/// A Regex query
#[derive(PartialEq, Eq, Debug, Serialize, Deserialize, Clone)]
pub struct RegexQuery {
    pub field: String,
    pub regex: String,
}

impl From<RegexQuery> for QueryAst {
    fn from(regex_query: RegexQuery) -> Self {
        Self::Regex(regex_query)
    }
}

impl RegexQuery {
    #[cfg(test)]
    pub fn from_field_value(field: impl ToString, regex: impl ToString) -> Self {
        Self {
            field: field.to_string(),
            regex: regex.to_string(),
        }
    }
}

impl RegexQuery {
    /// Resolves this regex query against the given schema and optionally
    /// applies case-insensitive matching when the field's tokenizer lowercases.
    ///
    /// When `tokenizer_manager` is provided and the field's tokenizer lowercases
    /// its output, the regex is automatically prepended with `(?i)` unless it
    /// already contains a case-insensitive flag.
    pub fn to_resolved(
        &self,
        schema: &TantivySchema,
        tokenizer_manager: Option<&TokenizerManager>,
    ) -> Result<ResolvedRegex, InvalidQuery> {
        let Some((field, field_entry, json_path)) = find_field_or_hit_dynamic(&self.field, schema)
        else {
            return Err(InvalidQuery::FieldDoesNotExist {
                full_path: self.field.clone(),
            });
        };
        let field_type = field_entry.field_type();

        let (tokenizer_name, json_path) = match field_type {
            FieldType::Str(text_options) => {
                let text_field_indexing = text_options.get_indexing_options().ok_or_else(|| {
                    InvalidQuery::SchemaError(format!(
                        "field {} is not full-text searchable",
                        field_entry.name()
                    ))
                })?;
                (text_field_indexing.tokenizer().to_string(), None)
            }
            FieldType::JsonObject(json_options) => {
                let text_field_indexing =
                    json_options.get_text_indexing_options().ok_or_else(|| {
                        InvalidQuery::SchemaError(format!(
                            "field {} is not full-text searchable",
                            field_entry.name()
                        ))
                    })?;
                let tokenizer_name = text_field_indexing.tokenizer().to_string();
                let byte_path_prefix = json_str_term_prefix(field, json_path, json_options);
                (tokenizer_name, Some(byte_path_prefix))
            }
            _ => {
                return Err(InvalidQuery::SchemaError(
                    "trying to run a regex query on a non-text field".to_string(),
                ));
            }
        };

        // If the field's tokenizer lowercases indexed terms and the regex
        // doesn't already contain a (?i) flag, automatically make the match
        // case-insensitive. Without this, a regex like `.*ECONNREFUSED.*`
        // would never match because the inverted index only contains
        // lowercase tokens.
        let does_lowercasing = tokenizer_manager
            .and_then(|tm| tm.tokenizer_does_lowercasing(&tokenizer_name))
            .unwrap_or(false);
        let regex = if does_lowercasing && !regex_has_case_insensitive_flag(&self.regex) {
            format!("(?i){}", self.regex)
        } else {
            self.regex.to_string()
        };

        Ok(ResolvedRegex {
            field,
            json_path,
            regex,
        })
    }
}

/// Builds a Tantivy automaton query for `regex`, using a compact [`AsciiLiteralDfa`] when the
/// pattern is a simple ASCII wildcard, rejecting `b'A'..=b'Z'` when `reject_ascii_uppercase` is
/// `true`, and omitting [`JsonPathPrefix`] when `json_path` is absent or empty.
pub(crate) fn build_regex_automaton_query(
    field: Field,
    json_path: Option<Vec<u8>>,
    regex: &str,
    reject_ascii_uppercase: bool,
) -> anyhow::Result<TantivyQueryAst> {
    let required_bytes =
        super::extract_required_bytes_from_regex_for_field(regex, reject_ascii_uppercase);
    if let Some(dfa) = AsciiLiteralDfa::try_from_regex_with_options(regex, reject_ascii_uppercase) {
        let automaton = Arc::new(dfa);
        return Ok(wrap_automaton_query(
            field,
            json_path,
            automaton,
            required_bytes,
        ));
    }
    let automaton = Arc::new(tantivy_fst::Regex::new(regex)?);
    if reject_ascii_uppercase {
        return Ok(wrap_automaton_query(
            field,
            json_path,
            Arc::new(RejectAsciiUppercase(automaton)),
            required_bytes,
        ));
    }
    Ok(wrap_automaton_query(
        field,
        json_path,
        automaton,
        required_bytes,
    ))
}

fn wrap_automaton_query<A>(
    field: Field,
    json_path: Option<Vec<u8>>,
    automaton: Arc<A>,
    required_bytes: Option<tantivy::termdict::RequiredBytes>,
) -> TantivyQueryAst
where
    A: tantivy_fst::Automaton + Send + Sync + 'static,
    A::State: Clone,
{
    match json_path {
        Some(prefix) if !prefix.is_empty() => AutomatonQuery {
            field,
            automaton: Arc::new(JsonPathPrefix { prefix, automaton }),
            required_bytes,
        }
        .into(),
        _ => AutomatonQuery {
            field,
            automaton,
            required_bytes,
        }
        .into(),
    }
}

impl BuildTantivyAst for RegexQuery {
    fn build_tantivy_ast_impl(
        &self,
        context: &BuildTantivyAstContext,
    ) -> Result<TantivyQueryAst, InvalidQuery> {
        let resolved = self.to_resolved(context.schema, Some(context.tokenizer_manager))?;
        let reject_ascii_uppercase = context
            .tokenizer_manager
            .field_guarantees_no_ascii_uppercase(context.schema, resolved.field)
            && (!matches!(
                context.schema.get_field_entry(resolved.field).field_type(),
                FieldType::JsonObject(_)
            ) || resolved
                .json_path
                .as_ref()
                .map(|prefix| !prefix.is_empty())
                .unwrap_or(false));
        let query = build_regex_automaton_query(
            resolved.field,
            resolved.json_path,
            &resolved.regex,
            reject_ascii_uppercase,
        )
        .context("failed to parse regex")?;
        Ok(query)
    }
}

mod prefix {
    use std::sync::Arc;

    use tantivy::query::{AutomatonWeight, EnableScoring, Query, Weight};
    use tantivy::schema::Field;
    use tantivy_fst::Automaton;

    /// Wraps a shared [`Automaton`] for a field whose tokenizer guarantees that indexed string
    /// values never contain ASCII uppercase bytes (`b'A'..=b'Z'`, `0x41..=0x5A`).
    ///
    /// Rejecting `b'A'..=b'Z'` transitions preserves the exact set of matched lowercased terms
    /// while preventing case-insensitive automatons (such as the automatic `(?i)` prefix added for
    /// lowercased fields) from matching SSTable index block boundaries spanning `'9'..'a'`
    /// (`0x39..0x61`) and coalescing multi-megabyte ranges of unrelated dictionary blocks.
    pub struct RejectAsciiUppercase<A>(pub Arc<A>);

    impl<A> Clone for RejectAsciiUppercase<A> {
        fn clone(&self) -> Self {
            RejectAsciiUppercase(self.0.clone())
        }
    }

    impl<A: Automaton> Automaton for RejectAsciiUppercase<A> {
        type State = Option<A::State>;

        #[inline(always)]
        fn start(&self) -> Self::State {
            Some(self.0.start())
        }

        #[inline(always)]
        fn is_match(&self, state: &Self::State) -> bool {
            match state {
                Some(inner) => self.0.is_match(inner),
                None => false,
            }
        }

        #[inline(always)]
        fn accept(&self, state: &Self::State, byte: u8) -> Self::State {
            if byte.is_ascii_uppercase() {
                return None;
            }
            state.as_ref().map(|inner| self.0.accept(inner, byte))
        }

        #[inline(always)]
        fn can_match(&self, state: &Self::State) -> bool {
            match state {
                Some(inner) => self.0.can_match(inner),
                None => false,
            }
        }

        #[inline(always)]
        fn will_always_match(&self, _state: &Self::State) -> bool {
            false
        }
    }

    pub struct JsonPathPrefix<A> {
        pub prefix: Vec<u8>,
        pub automaton: Arc<A>,
    }

    // we need to implement manually because the std adds an unnecessary bound `A: Clone`
    impl<A> Clone for JsonPathPrefix<A> {
        fn clone(&self) -> Self {
            JsonPathPrefix {
                prefix: self.prefix.clone(),
                automaton: self.automaton.clone(),
            }
        }
    }

    #[derive(Clone, Debug, PartialEq)]
    pub enum JsonPathPrefixState<A> {
        Prefix(usize),
        Inner(A),
        PrefixFailed,
    }

    /// Zero-overhead `Clone` adapter allowing an `Arc<A>` automaton to be passed by value to
    /// term-dictionary stream APIs without wrapping in `JsonPathPrefix`.
    #[repr(transparent)]
    pub struct SharedAutomaton<A>(pub Arc<A>);

    impl<A> Clone for SharedAutomaton<A> {
        fn clone(&self) -> Self {
            SharedAutomaton(self.0.clone())
        }
    }

    impl<A: Automaton> Automaton for SharedAutomaton<A> {
        type State = A::State;

        #[inline(always)]
        fn start(&self) -> Self::State {
            self.0.start()
        }

        #[inline(always)]
        fn is_match(&self, state: &Self::State) -> bool {
            self.0.is_match(state)
        }

        #[inline(always)]
        fn accept(&self, state: &Self::State, byte: u8) -> Self::State {
            self.0.accept(state, byte)
        }

        #[inline(always)]
        fn can_match(&self, state: &Self::State) -> bool {
            self.0.can_match(state)
        }

        #[inline(always)]
        fn will_always_match(&self, state: &Self::State) -> bool {
            self.0.will_always_match(state)
        }
    }

    impl<A: Automaton> Automaton for JsonPathPrefix<A> {
        type State = JsonPathPrefixState<A::State>;

        #[inline(always)]
        fn start(&self) -> Self::State {
            if self.prefix.is_empty() {
                JsonPathPrefixState::Inner(self.automaton.start())
            } else {
                JsonPathPrefixState::Prefix(0)
            }
        }

        #[inline(always)]
        fn is_match(&self, state: &Self::State) -> bool {
            match state {
                JsonPathPrefixState::Prefix(_) => false,
                JsonPathPrefixState::Inner(inner_state) => self.automaton.is_match(inner_state),
                JsonPathPrefixState::PrefixFailed => false,
            }
        }

        #[inline(always)]
        fn accept(&self, state: &Self::State, byte: u8) -> Self::State {
            match state {
                JsonPathPrefixState::Prefix(i) => {
                    if self.prefix.get(*i) != Some(&byte) {
                        return JsonPathPrefixState::PrefixFailed;
                    }
                    let next_pos = i + 1;
                    if next_pos == self.prefix.len() {
                        JsonPathPrefixState::Inner(self.automaton.start())
                    } else {
                        JsonPathPrefixState::Prefix(next_pos)
                    }
                }
                JsonPathPrefixState::Inner(inner_state) => {
                    JsonPathPrefixState::Inner(self.automaton.accept(inner_state, byte))
                }
                JsonPathPrefixState::PrefixFailed => JsonPathPrefixState::PrefixFailed,
            }
        }

        #[inline(always)]
        fn can_match(&self, state: &Self::State) -> bool {
            match state {
                JsonPathPrefixState::Prefix(_) => true,
                JsonPathPrefixState::Inner(inner_state) => self.automaton.can_match(inner_state),
                JsonPathPrefixState::PrefixFailed => false,
            }
        }

        #[inline(always)]
        fn will_always_match(&self, state: &Self::State) -> bool {
            match state {
                JsonPathPrefixState::Prefix(_) => false,
                JsonPathPrefixState::Inner(inner_state) => {
                    self.automaton.will_always_match(inner_state)
                }
                JsonPathPrefixState::PrefixFailed => false,
            }
        }
    }

    // we don't use RegexQuery to handle our path. We could tinker with the regex to embed
    // json field path inside, but that seems not as clean, and would prevent support of
    // case-insensitive search in the future (we would also make the path insensitive,
    // which we shouldn't)
    pub struct AutomatonQuery<A> {
        pub automaton: Arc<A>,
        pub field: Field,
        pub required_bytes: Option<tantivy::termdict::RequiredBytes>,
    }

    impl<A> std::fmt::Debug for AutomatonQuery<A> {
        fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
            f.debug_struct("AutomatonQuery")
                .field("field", &self.field)
                .field("automaton", &std::any::type_name::<A>())
                .field("required_bytes", &self.required_bytes)
                .finish()
        }
    }

    impl<A> Clone for AutomatonQuery<A> {
        fn clone(&self) -> Self {
            AutomatonQuery {
                automaton: self.automaton.clone(),
                field: self.field,
                required_bytes: self.required_bytes,
            }
        }
    }

    impl<A: Automaton + Send + Sync + 'static> Query for AutomatonQuery<A>
    where A::State: Clone
    {
        fn weight(&self, _enabled_scoring: EnableScoring<'_>) -> tantivy::Result<Box<dyn Weight>> {
            Ok(Box::new(
                AutomatonWeight::<A>::new(self.field, self.automaton.clone())
                    .with_required_bytes(self.required_bytes),
            ))
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use tantivy::schema::{Schema as TantivySchema, TEXT, TextFieldIndexing, TextOptions};
    use tantivy_fst::{Automaton, Regex};

    use super::prefix::JsonPathPrefixState;
    use super::{JsonPathPrefix, RegexQuery, regex_has_case_insensitive_flag};
    use crate::tokenizers::create_default_quickwit_tokenizer_manager;

    #[test]
    fn test_regex_has_case_insensitive_flag() {
        assert!(regex_has_case_insensitive_flag("(?i)abc"));
        assert!(regex_has_case_insensitive_flag("(?is)abc"));
        assert!(regex_has_case_insensitive_flag("(?mi)abc"));
        assert!(regex_has_case_insensitive_flag("(?sim)abc"));
        assert!(!regex_has_case_insensitive_flag("(?s)abc"));
        assert!(!regex_has_case_insensitive_flag("(?m)abc"));
        assert!(!regex_has_case_insensitive_flag("abc"));
        assert!(!regex_has_case_insensitive_flag("abc(?i)def"));
        assert!(!regex_has_case_insensitive_flag("(?"));
    }

    #[test]
    fn test_regex_query_text_field() {
        let mut schema_builder = TantivySchema::builder();
        schema_builder.add_text_field("field", TEXT);
        let schema = schema_builder.build();

        let query = RegexQuery {
            field: "field".to_string(),
            regex: "abc.*xyz".to_string(),
        };
        let resolved = query.to_resolved(&schema, None).unwrap();
        assert_eq!(resolved.field, schema.get_field("field").unwrap());
        assert!(resolved.json_path.is_none());
        assert_eq!(resolved.regex, query.regex);
    }

    #[test]
    fn test_regex_query_json_field() {
        let mut schema_builder = TantivySchema::builder();
        schema_builder.add_json_field("field", TEXT);
        let schema = schema_builder.build();

        let query = RegexQuery {
            field: "field.sub.field".to_string(),
            regex: "abc.*xyz".to_string(),
        };
        let resolved = query.to_resolved(&schema, None).unwrap();
        assert_eq!(resolved.field, schema.get_field("field").unwrap());
        assert_eq!(resolved.json_path.unwrap(), b"sub\x01field\0s");
        assert_eq!(resolved.regex, query.regex);

        // i believe this is how concatenated field behave
        let query_empty_path = RegexQuery {
            field: "field".to_string(),
            regex: "abc.*xyz".to_string(),
        };
        let resolved = query_empty_path.to_resolved(&schema, None).unwrap();
        assert_eq!(resolved.field, schema.get_field("field").unwrap());
        assert_eq!(resolved.json_path.unwrap(), b"\0s");
        assert_eq!(resolved.regex, query_empty_path.regex);
    }

    #[test]
    fn test_regex_case_insensitive_with_lowercasing_tokenizer() {
        let tokenizer_manager = create_default_quickwit_tokenizer_manager();
        let mut schema_builder = TantivySchema::builder();
        schema_builder.add_text_field("field", TEXT);
        let schema = schema_builder.build();

        let query = RegexQuery {
            field: "field".to_string(),
            regex: ".*ECONNREFUSED.*".to_string(),
        };
        let resolved = query
            .to_resolved(&schema, Some(&tokenizer_manager))
            .unwrap();
        assert_eq!(resolved.regex, "(?i).*ECONNREFUSED.*");
    }

    #[test]
    fn test_regex_already_case_insensitive_not_doubled() {
        let tokenizer_manager = create_default_quickwit_tokenizer_manager();
        let mut schema_builder = TantivySchema::builder();
        schema_builder.add_text_field("field", TEXT);
        let schema = schema_builder.build();

        let query = RegexQuery {
            field: "field".to_string(),
            regex: "(?i).*ECONNREFUSED.*".to_string(),
        };
        let resolved = query
            .to_resolved(&schema, Some(&tokenizer_manager))
            .unwrap();
        // must NOT be doubled to (?i)(?i)...
        assert_eq!(resolved.regex, "(?i).*ECONNREFUSED.*");
    }

    #[test]
    fn test_regex_combined_flags_not_doubled() {
        let tokenizer_manager = create_default_quickwit_tokenizer_manager();
        let mut schema_builder = TantivySchema::builder();
        schema_builder.add_text_field("field", TEXT);
        let schema = schema_builder.build();

        let query = RegexQuery {
            field: "field".to_string(),
            regex: "(?is).*test.*".to_string(),
        };
        let resolved = query
            .to_resolved(&schema, Some(&tokenizer_manager))
            .unwrap();
        // (?is) already contains 'i', should not prepend (?i)
        assert_eq!(resolved.regex, "(?is).*test.*");
    }

    #[test]
    fn test_regex_no_case_insensitive_with_raw_tokenizer() {
        let tokenizer_manager = create_default_quickwit_tokenizer_manager();
        let mut schema_builder = TantivySchema::builder();
        let text_options = TextOptions::default()
            .set_indexing_options(TextFieldIndexing::default().set_tokenizer("raw"));
        schema_builder.add_text_field("raw_field", text_options);
        let schema = schema_builder.build();

        let query = RegexQuery {
            field: "raw_field".to_string(),
            regex: "abc.*xyz".to_string(),
        };
        let resolved = query
            .to_resolved(&schema, Some(&tokenizer_manager))
            .unwrap();
        // raw tokenizer does not lowercase, regex should be unchanged
        assert_eq!(resolved.regex, "abc.*xyz");
    }

    #[test]
    fn test_regex_without_tokenizer_manager() {
        let mut schema_builder = TantivySchema::builder();
        schema_builder.add_text_field("field", TEXT);
        let schema = schema_builder.build();

        let query = RegexQuery {
            field: "field".to_string(),
            regex: ".*UPPER.*".to_string(),
        };
        // without tokenizer_manager, no (?i) is added
        let resolved = query.to_resolved(&schema, None).unwrap();
        assert_eq!(resolved.regex, ".*UPPER.*");
    }

    #[test]
    fn test_regex_json_field() {
        let mut schema_builder = TantivySchema::builder();
        schema_builder.add_json_field("field", TEXT);
        let schema = schema_builder.build();

        let query = RegexQuery {
            field: "field.key".to_string(),
            regex: "abc".to_string(),
        };
        let resolved = query.to_resolved(&schema, None).unwrap();
        assert!(resolved.json_path.is_some());
    }

    #[test]
    fn test_json_prefix_automaton_empty_path() {
        let regex = Arc::new(Regex::new("e(f|g.*)").unwrap());
        let empty_path_automaton = JsonPathPrefix {
            prefix: Vec::new(),
            automaton: regex.clone(),
        };

        let start = empty_path_automaton.start();
        assert_eq!(start, JsonPathPrefixState::Inner(regex.start()));
    }

    #[test]
    fn test_json_prefix_automaton() {
        let regex = Arc::new(Regex::new("e(f|g.*)").unwrap());
        let automaton = JsonPathPrefix {
            prefix: b"ab".to_vec(),
            automaton: regex.clone(),
        };

        let start = automaton.start();
        assert!(matches!(start, JsonPathPrefixState::Prefix(_)));
        assert!(automaton.can_match(&start));
        assert!(!automaton.is_match(&start));

        let miss = automaton.accept(&start, b'g');
        assert_eq!(miss, JsonPathPrefixState::PrefixFailed);
        // supporting this is important for optimisation
        assert!(!automaton.can_match(&miss));
        assert!(!automaton.is_match(&miss));

        let a = automaton.accept(&start, b'a');
        assert!(matches!(a, JsonPathPrefixState::Prefix(_)));
        assert!(automaton.can_match(&a));
        assert!(!automaton.is_match(&a));

        let ab = automaton.accept(&a, b'b');
        assert_eq!(ab, JsonPathPrefixState::Inner(regex.start()));
        assert!(automaton.can_match(&ab));
        assert!(!automaton.is_match(&ab));

        // starting here, we just take that we passthrough correctly,
        // and reply to can_match as well as possible
        // (we don't test will_always_match because Regex doesn't support it)
        let abc = automaton.accept(&ab, b'c');
        assert!(matches!(abc, JsonPathPrefixState::Inner(_)));
        assert!(!automaton.can_match(&abc));
        assert!(!automaton.is_match(&abc));

        let abe = automaton.accept(&ab, b'e');
        assert!(matches!(abe, JsonPathPrefixState::Inner(_)));
        assert!(automaton.can_match(&abe));
        assert!(!automaton.is_match(&abe));

        let abef = automaton.accept(&abe, b'f');
        assert!(matches!(abef, JsonPathPrefixState::Inner(_)));
        assert!(automaton.can_match(&abef));
        assert!(automaton.is_match(&abef));

        let abefg = automaton.accept(&abef, b'g');
        assert!(matches!(abefg, JsonPathPrefixState::Inner(_)));
        assert!(!automaton.can_match(&abefg));
        assert!(!automaton.is_match(&abefg));

        let abeg = automaton.accept(&abe, b'g');
        assert!(matches!(abeg, JsonPathPrefixState::Inner(_)));
        assert!(automaton.can_match(&abeg));
        assert!(automaton.is_match(&abeg));

        let abegh = automaton.accept(&abeg, b'h');
        assert!(matches!(abegh, JsonPathPrefixState::Inner(_)));
        assert!(automaton.can_match(&abegh));
        assert!(automaton.is_match(&abegh));
    }

    #[test]
    fn test_reject_ascii_uppercase_automaton() {
        use super::RejectAsciiUppercase;

        let case_insensitive = Arc::new(Regex::new("(?i)conn.*").unwrap());
        let wrapped = RejectAsciiUppercase(case_insensitive);

        // Lowercase "conn1" matches normally.
        let mut state = wrapped.start();
        for &byte in b"conn1" {
            state = wrapped.accept(&state, byte);
            assert!(wrapped.can_match(&state));
        }
        assert!(wrapped.is_match(&state));

        // ASCII uppercase 'C' immediately transitions to a dead state (`!can_match`), preventing
        // SSTable block-range checks across ('9'..'a') from matching 'C'.
        let upper_state = wrapped.accept(&wrapped.start(), b'C');
        assert!(!wrapped.can_match(&upper_state));
        assert!(!wrapped.is_match(&upper_state));

        // Inside `JsonPathPrefix`, uppercase bytes in the JSON path prefix must still match.
        let json_wrapped = JsonPathPrefix {
            prefix: b"ServiceName\0s".to_vec(),
            automaton: Arc::new(wrapped),
        };
        let mut json_state = json_wrapped.start();
        for &byte in b"ServiceName\0sconn1" {
            json_state = json_wrapped.accept(&json_state, byte);
            assert!(json_wrapped.can_match(&json_state));
        }
        assert!(json_wrapped.is_match(&json_state));
    }
}
