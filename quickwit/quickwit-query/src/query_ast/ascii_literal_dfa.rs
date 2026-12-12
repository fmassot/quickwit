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

use tantivy_fst::Automaton;

/// Caps the literal length so `num_states <= 66` fits in `u8` and the transition table stays
/// under 8.5 KiB (comfortably L1-cache resident).
const MAX_LITERAL_LEN: usize = 64;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum MatchMode {
    Prefix,
    Suffix,
    Substring,
}

/// Compact `u8`-state DFA for simple ASCII wildcard/regex patterns:
/// `<lit>.*` (prefix), `.*<lit>` (suffix), and `.*<lit>.*` (substring), with optional leading
/// `(?i)` / `(?s)` flags.
///
/// Compared to `tantivy_fst::Regex` (whose DFA stores `[Option<usize>; 256]` plus NFA instruction
/// lists — >4 KiB per state — with a 16-byte `Option<usize>` state), this automaton uses a 1-byte
/// `u8` state and 128 bytes per state (e.g. 768 bytes total for a 4-byte pattern like `.*tion` or
/// `.*nnec.*`), eliminating cache misses and state-stack bloat during term dictionary scans.
///
/// Hidden contracts:
/// - Equivalence with `tantivy_fst::Regex` assumes valid UTF-8 terms (guaranteed for Tantivy text
///   fields and JSON string terms stored under `json_str_term_prefix`). Non-ASCII bytes (`>= 0x80`)
///   cannot appear inside ASCII characters because UTF-8 is self-synchronizing.
/// - When `(?i)` is active, ASCII `k`/`K` and `s`/`S` are rejected (falling back to
///   `tantivy_fst::Regex`) because Unicode simple case folding maps `U+212A` (`K`) to `k`/`K` and
///   `U+017F` (`ſ`) to `s`/`S`.
#[derive(Clone, Debug)]
pub struct AsciiLiteralDfa {
    /// Transition table indexed by `[state][ascii_byte]` (`state <= dead_state`, `byte < 128`).
    table: Arc<[[u8; 128]]>,
    match_state: u8,
    dead_state: u8,
    /// States `>= sticky_from` remain unchanged on non-ASCII bytes (`>= 0x80`).
    sticky_from: u8,
    /// Target state on non-ASCII bytes when `state < sticky_from` (`0` for suffix/substring,
    /// `dead_state` for prefix).
    non_ascii_reset: u8,
    always_match_on_accept: bool,
}

impl AsciiLiteralDfa {
    /// Compiles `pattern` into an [`AsciiLiteralDfa`] if it is a supported simple ASCII wildcard
    /// regex, or returns `None` so callers fall back to `tantivy_fst::Regex`.
    pub fn try_from_regex(pattern: &str) -> Option<Self> {
        Self::try_from_regex_with_options(pattern, false)
    }

    /// Like [`Self::try_from_regex`], additionally rejecting ASCII uppercase bytes
    /// (`b'A'..=b'Z'`) when `reject_ascii_uppercase` is `true` (for lowercased fields).
    pub fn try_from_regex_with_options(
        pattern: &str,
        reject_ascii_uppercase: bool,
    ) -> Option<Self> {
        let (case_insensitive, dot_matches_new_line, body) = parse_leading_flags(pattern)?;
        let (has_leading_star, rest) = match body.strip_prefix(".*") {
            Some(stripped) => (true, stripped),
            None => (false, body),
        };

        let bytes = rest.as_bytes();
        let mut literal = Vec::with_capacity(bytes.len().min(MAX_LITERAL_LEN));
        let mut has_trailing_star = false;
        let mut idx = 0;
        while idx < bytes.len() {
            if &bytes[idx..] == b".*" {
                has_trailing_star = true;
                idx += 2;
                break;
            }
            let raw_byte = bytes[idx];
            if !raw_byte.is_ascii() || raw_byte == b'\n' {
                return None;
            }
            let literal_byte = if raw_byte == b'\\' {
                idx += 1;
                let escaped = *bytes.get(idx)?;
                // Only unescape regex metacharacters escaped by `regex::escape`; reject
                // character classes, assertions (e.g. `\<`, `\>`), and other escapes.
                if !is_escapable_regex_char(escaped) {
                    return None;
                }
                idx += 1;
                escaped
            } else if is_regex_meta(raw_byte) {
                return None;
            } else {
                idx += 1;
                raw_byte
            };
            if literal.len() == MAX_LITERAL_LEN {
                return None;
            }
            if case_insensitive {
                let lowered = literal_byte.to_ascii_lowercase();
                // U+212A (KELVIN SIGN) folds to 'k' and U+017F (LONG S) folds to 's'.
                if lowered == b'k' || lowered == b's' {
                    return None;
                }
                literal.push(lowered);
            } else {
                literal.push(literal_byte);
            }
        }
        debug_assert_eq!(idx, bytes.len());

        if literal.is_empty() {
            return None;
        }
        let mode = match (has_leading_star, has_trailing_star) {
            (false, true) => MatchMode::Prefix,
            (true, false) => MatchMode::Suffix,
            (true, true) => MatchMode::Substring,
            (false, false) => return None,
        };

        Some(Self::build(
            &literal,
            mode,
            case_insensitive,
            dot_matches_new_line,
            reject_ascii_uppercase,
        ))
    }

    fn build(
        literal: &[u8],
        mode: MatchMode,
        case_insensitive: bool,
        dot_matches_new_line: bool,
        reject_ascii_uppercase: bool,
    ) -> Self {
        let literal_len = literal.len();
        let match_state = literal_len as u8;
        let dead_state = (literal_len + 1) as u8;
        let num_states = literal_len + 2;

        let mut table = match mode {
            MatchMode::Prefix => {
                let mut rows = vec![[dead_state; 128]; num_states];
                for (state, &expected) in literal.iter().enumerate() {
                    set_literal_transition(
                        &mut rows[state],
                        expected,
                        (state + 1) as u8,
                        case_insensitive,
                    );
                }
                rows[literal_len].fill(match_state);
                rows
            }
            MatchMode::Suffix | MatchMode::Substring => {
                let mut rows = vec![[0u8; 128]; num_states];
                set_literal_transition(&mut rows[0], literal[0], 1, case_insensitive);
                let mut restart_state: usize = 0;
                for state in 1..literal_len {
                    let fallback_row = rows[restart_state];
                    rows[state] = fallback_row;
                    let expected = literal[state];
                    set_literal_transition(
                        &mut rows[state],
                        expected,
                        (state + 1) as u8,
                        case_insensitive,
                    );
                    restart_state = rows[restart_state][expected as usize] as usize;
                }
                if mode == MatchMode::Substring {
                    rows[literal_len].fill(match_state);
                } else {
                    rows[literal_len] = rows[restart_state];
                }
                rows
            }
        };

        if !dot_matches_new_line {
            for row in &mut table[..=literal_len] {
                row[b'\n' as usize] = dead_state;
            }
        }
        if reject_ascii_uppercase {
            for row in &mut table[..=literal_len] {
                row[b'A' as usize..=b'Z' as usize].fill(dead_state);
            }
        }
        table[dead_state as usize].fill(dead_state);

        let (sticky_from, non_ascii_reset) = match mode {
            MatchMode::Prefix => (match_state, dead_state),
            MatchMode::Suffix => (dead_state, 0),
            MatchMode::Substring => (match_state, 0),
        };
        let always_match_on_accept = !reject_ascii_uppercase
            && dot_matches_new_line
            && matches!(mode, MatchMode::Prefix | MatchMode::Substring);

        Self {
            table: Arc::from(table),
            match_state,
            dead_state,
            sticky_from,
            non_ascii_reset,
            always_match_on_accept,
        }
    }
}

impl Automaton for AsciiLiteralDfa {
    type State = u8;

    #[inline(always)]
    fn start(&self) -> u8 {
        0
    }

    #[inline(always)]
    fn is_match(&self, state: &u8) -> bool {
        *state == self.match_state
    }

    #[inline(always)]
    fn can_match(&self, state: &u8) -> bool {
        *state != self.dead_state
    }

    #[inline(always)]
    fn will_always_match(&self, state: &u8) -> bool {
        self.always_match_on_accept && *state == self.match_state
    }

    #[inline(always)]
    fn accept(&self, state: &u8, byte: u8) -> u8 {
        let current = *state;
        if byte < 128 {
            self.table[current as usize][byte as usize]
        } else if current >= self.sticky_from {
            current
        } else {
            self.non_ascii_reset
        }
    }
}

fn parse_leading_flags(pattern: &str) -> Option<(bool, bool, &str)> {
    let Some(rest) = pattern.strip_prefix("(?") else {
        return Some((false, false, pattern));
    };
    let close_idx = rest.find(')')?;
    if close_idx == 0 {
        return None;
    }
    let mut case_insensitive = false;
    let mut dot_matches_new_line = false;
    for byte in rest[..close_idx].bytes() {
        match byte {
            b'i' => case_insensitive = true,
            b's' => dot_matches_new_line = true,
            _ => return None,
        }
    }
    Some((
        case_insensitive,
        dot_matches_new_line,
        &rest[close_idx + 1..],
    ))
}

#[inline]
fn is_regex_meta(byte: u8) -> bool {
    matches!(
        byte,
        b'.' | b'*'
            | b'+'
            | b'?'
            | b'('
            | b')'
            | b'['
            | b']'
            | b'{'
            | b'}'
            | b'|'
            | b'^'
            | b'$'
            | b'\\'
    )
}

#[inline]
fn is_escapable_regex_char(byte: u8) -> bool {
    is_regex_meta(byte) || matches!(byte, b'#' | b'&' | b'-' | b'~')
}

#[inline]
fn set_literal_transition(row: &mut [u8; 128], byte: u8, next_state: u8, case_insensitive: bool) {
    row[byte as usize] = next_state;
    if case_insensitive && byte.is_ascii_lowercase() {
        row[byte.to_ascii_uppercase() as usize] = next_state;
    }
}

#[cfg(test)]
mod tests {
    use tantivy_fst::{Automaton, Regex};

    use super::*;

    fn eval<A: Automaton>(automaton: &A, input: &str) -> bool {
        let mut state = automaton.start();
        for &byte in input.as_bytes() {
            state = automaton.accept(&state, byte);
        }
        automaton.is_match(&state)
    }

    #[test]
    fn test_matches_tantivy_fst_regex_across_patterns_and_inputs() {
        let patterns = [
            "conn.*",
            "(?i)conn.*",
            "(?s)conn.*",
            "(?is)conn.*",
            ".*tion",
            "(?i).*tion",
            "(?s).*tion",
            "(?si).*tion",
            ".*nnec.*",
            "(?i).*nnec.*",
            "(?s).*nnec.*",
            "(?is).*nnec.*",
            ".*a",
            ".*a.*",
            "a.*",
            ".*aa",
            ".*aabaa",
            "(?i).*aabaa.*",
            ".*sk",
            ".*foo\\.bar.*",
            ".*foo\\\\.*",
            "foo\\-bar.*",
            "123.*",
        ];
        let inputs = [
            "",
            "a",
            "aa",
            "aaa",
            "aab",
            "aabaa",
            "aabaabaa",
            "aabaab",
            "AABAABAA",
            "conn",
            "connection",
            "CONNection",
            "xconnection",
            "tion",
            "TION",
            "attention",
            "tionx",
            "nnec",
            "nnnec",
            "nnennec",
            "NNEC",
            "foo.bar",
            "fooXbar",
            "foo\\",
            "foo\\bar",
            "foo-bar-baz",
            "sk",
            "SK",
            "123",
            "1234",
            "conn\nend",
            "start\ntion",
            "a\nnnec\nb",
            "café_tion",
            "café_nnec_日本語",
            "conn_日本語",
            "日本語_conn",
            "K",
            "ſ",
        ];

        for pattern in patterns {
            let dfa = AsciiLiteralDfa::try_from_regex(pattern)
                .unwrap_or_else(|| panic!("expected pattern `{pattern}` to compile"));
            let dfa_lower = AsciiLiteralDfa::try_from_regex_with_options(pattern, true).unwrap();
            let fst_regex = Regex::new(pattern).unwrap();
            for input in inputs {
                let expected = eval(&fst_regex, input);
                assert_eq!(
                    eval(&dfa, input),
                    expected,
                    "pattern `{pattern}` on `{input:?}`"
                );
                let has_upper = input.bytes().any(|byte| byte.is_ascii_uppercase());
                assert_eq!(eval(&dfa_lower, input), expected && !has_upper);
            }
        }
    }

    #[test]
    fn test_all_ascii_punctuation_escapes_match_fst_regex() {
        for byte in 0u8..128 {
            if !byte.is_ascii_punctuation() {
                continue;
            }
            let ch = byte as char;
            let pattern = format!(".*\\{ch}.*");
            let dfa_opt = AsciiLiteralDfa::try_from_regex(&pattern);
            if regex::escape(&ch.to_string()).starts_with('\\') {
                assert!(
                    dfa_opt.is_some(),
                    "expected regex::escape character `{ch}` to be supported"
                );
            }
            let Some(dfa) = dfa_opt else {
                continue;
            };
            let fst_regex = Regex::new(&pattern)
                .unwrap_or_else(|err| panic!("fst Regex rejected `{pattern}`: {err}"));
            let matching = format!("ab{ch}cd");
            let non_matching = if ch == 'x' { "abcd" } else { "abxcd" };
            assert_eq!(eval(&dfa, &matching), eval(&fst_regex, &matching));
            assert_eq!(eval(&dfa, non_matching), eval(&fst_regex, non_matching));
        }
    }

    #[test]
    fn test_only_k_and_s_have_non_ascii_unicode_case_folds() {
        // Guard the hidden contract: among all non-ASCII Unicode scalar values, only U+017F ('ſ')
        // and U+212A ('K') match an ASCII character under `(?i)` in `tantivy_fst::Regex`.
        for ascii_lower in b'a'..=b'z' {
            if ascii_lower == b'k' || ascii_lower == b's' {
                continue;
            }
            let pattern = format!("(?i){}", ascii_lower as char);
            let fst_regex = Regex::new(&pattern).unwrap();
            let mut buf = [0u8; 4];
            for code in 0x80u32..=0x10_FFFF {
                let Some(ch) = char::from_u32(code) else {
                    continue;
                };
                let encoded = ch.encode_utf8(&mut buf);
                assert!(
                    !eval(&fst_regex, encoded),
                    "unexpected non-ASCII match U+{code:04X} ({ch}) for `{pattern}`"
                );
            }
        }
    }

    #[test]
    fn test_unsupported_patterns_return_none() {
        #[rustfmt::skip]
        let unsupported = [
            "", ".*", ".*.*", "exact", "(?i)exact", "(?i).*key", "(?i).*Key.*", "(?i).*status",
            "(?i)Status.*", "(?m).*tion", "(?-i).*tion", "(?i:.*tion)", "().*tion", "c.che",
            ".*a+.*", ".*a?.*", ".*a|b.*", ".*[ab].*", ".*\\d.*", ".*\\w.*", ".*foo\\.*",
            ".*café", ".*a\nb", ".*foo.*bar", ".*\\",
        ];
        for pattern in unsupported {
            assert!(
                AsciiLiteralDfa::try_from_regex(pattern).is_none(),
                "expected `{pattern}` to fall back"
            );
        }
        let too_long = format!(".*{}", "a".repeat(MAX_LITERAL_LEN + 1));
        assert!(AsciiLiteralDfa::try_from_regex(&too_long).is_none());
    }
}
