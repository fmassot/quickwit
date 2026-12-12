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

use regex_syntax::hir::{Class, Hir, HirKind, Literal};
use tantivy::termdict::RequiredBytes;

/// Extracts an optional `1..=3` byte pre-filter guaranteed to intersect every UTF-8/byte key
/// matched by `regex`.
///
/// Soundness contract: if `Some(required)` is returned, then **every** byte string accepted by
/// `tantivy_fst::Regex::new(regex)` contains at least one byte in `required`. When multiple
/// required candidates exist (e.g. `Concat`), non-hexadecimal bytes (`g..=z`, `_`, etc.) are
/// preferred over hex digits (`0..=9`, `a..=f`, `A..=F`) so log dictionaries dominated by hex
/// trace/span/UUID tokens skip `>99%` of SSTable blocks.
pub fn extract_required_bytes_from_regex(regex: &str) -> Option<RequiredBytes> {
    extract_required_bytes_from_regex_for_field(regex, false)
}

/// Like [`extract_required_bytes_from_regex`], additionally pruning `b'A'..=b'Z'` candidates when
/// `reject_ascii_uppercase` guarantees no matched field value contains ASCII uppercase bytes.
pub fn extract_required_bytes_from_regex_for_field(
    regex: &str,
    reject_ascii_uppercase: bool,
) -> Option<RequiredBytes> {
    let hir = regex_syntax::Parser::new().parse(regex).ok()?;
    required_bytes_from_hir(&hir, reject_ascii_uppercase)
}

fn selectivity_score(required: RequiredBytes) -> (bool, u8) {
    match required {
        RequiredBytes::One(b0) => (!b0.is_ascii_hexdigit(), 3),
        RequiredBytes::Two(b0, b1) => (!b0.is_ascii_hexdigit() && !b1.is_ascii_hexdigit(), 2),
        RequiredBytes::Three(b0, b1, b2) => (
            !b0.is_ascii_hexdigit() && !b1.is_ascii_hexdigit() && !b2.is_ascii_hexdigit(),
            1,
        ),
    }
}

fn required_bytes_as_array(required: RequiredBytes) -> ([u8; 3], usize) {
    match required {
        RequiredBytes::One(b0) => ([b0, 0, 0], 1),
        RequiredBytes::Two(b0, b1) => ([b0, b1, 0], 2),
        RequiredBytes::Three(b0, b1, b2) => ([b0, b1, b2], 3),
    }
}

fn required_bytes_from_hir(hir: &Hir, reject_ascii_uppercase: bool) -> Option<RequiredBytes> {
    let max_range_span: u32 = if reject_ascii_uppercase { 3 + 26 } else { 3 };
    match hir.kind() {
        HirKind::Empty | HirKind::Look(_) => None,
        HirKind::Literal(Literal(bytes)) => bytes
            .iter()
            .copied()
            .map(RequiredBytes::One)
            .max_by_key(|&candidate| selectivity_score(candidate)),
        HirKind::Class(Class::Bytes(byte_class)) => {
            let mut collected = [0u8; 3];
            let mut count = 0usize;
            for range in byte_class.ranges() {
                if u32::from(range.end() - range.start()) >= max_range_span {
                    return None;
                }
                for byte in range.start()..=range.end() {
                    if reject_ascii_uppercase && byte.is_ascii_uppercase() {
                        continue;
                    }
                    if !collected[..count].contains(&byte) {
                        if count == 3 {
                            return None;
                        }
                        collected[count] = byte;
                        count += 1;
                    }
                }
            }
            RequiredBytes::from_slice(&collected[..count])
        }
        HirKind::Class(Class::Unicode(unicode_class)) => {
            let mut collected = [0u8; 3];
            let mut count = 0usize;
            for range in unicode_class.ranges() {
                if (range.end() as u32) - (range.start() as u32) >= max_range_span {
                    return None;
                }
                for ch in range.start()..=range.end() {
                    if reject_ascii_uppercase && ch.is_ascii_uppercase() {
                        continue;
                    }
                    let mut utf8_buf = [0u8; 4];
                    // Every occurrence of `ch` in UTF-8 begins with `utf8_buf[0]`, so any string
                    // containing `ch` must contain `utf8_buf[0]`.
                    let first_byte = ch.encode_utf8(&mut utf8_buf).as_bytes()[0];
                    if !collected[..count].contains(&first_byte) {
                        if count == 3 {
                            return None;
                        }
                        collected[count] = first_byte;
                        count += 1;
                    }
                }
            }
            RequiredBytes::from_slice(&collected[..count])
        }
        HirKind::Capture(capture) => required_bytes_from_hir(&capture.sub, reject_ascii_uppercase),
        HirKind::Repetition(repetition) => {
            if repetition.min >= 1 {
                required_bytes_from_hir(&repetition.sub, reject_ascii_uppercase)
            } else {
                None
            }
        }
        HirKind::Concat(subs) => subs
            .iter()
            .filter_map(|sub| required_bytes_from_hir(sub, reject_ascii_uppercase))
            .max_by_key(|&candidate| selectivity_score(candidate)),
        HirKind::Alternation(branches) => {
            if branches.is_empty() {
                return None;
            }
            let mut union_bytes = [0u8; 3];
            let mut union_len = 0usize;
            for branch in branches {
                let branch_req = required_bytes_from_hir(branch, reject_ascii_uppercase)?;
                let (branch_bytes, branch_len) = required_bytes_as_array(branch_req);
                for &byte in &branch_bytes[..branch_len] {
                    if !union_bytes[..union_len].contains(&byte) {
                        if union_len == 3 {
                            return None;
                        }
                        union_bytes[union_len] = byte;
                        union_len += 1;
                    }
                }
            }
            RequiredBytes::from_slice(&union_bytes[..union_len])
        }
    }
}

#[cfg(test)]
mod tests {
    use tantivy::termdict::RequiredBytes;

    use super::{extract_required_bytes_from_regex, extract_required_bytes_from_regex_for_field};

    #[test]
    fn test_extract_required_bytes_prefers_non_hex() {
        // 'e' and 'c' are ASCII hex digits; 'n' is not and must be preferred.
        assert_eq!(
            extract_required_bytes_from_regex(".*nnec.*"),
            Some(RequiredBytes::One(b'n'))
        );
        let tion = extract_required_bytes_from_regex(".*tion").unwrap();
        assert!(matches!(
            tion,
            RequiredBytes::One(b't' | b'i' | b'o' | b'n')
        ));
        // Only hex characters present: still extracts a single required byte.
        assert!(matches!(
            extract_required_bytes_from_regex(".*deadbeef.*"),
            Some(RequiredBytes::One(_))
        ));
    }

    #[test]
    fn test_extract_required_bytes_case_insensitive_and_unicode_folds() {
        assert_eq!(
            extract_required_bytes_from_regex("(?i)c.che"),
            Some(RequiredBytes::Two(b'H', b'h'))
        );
        assert_eq!(
            extract_required_bytes_from_regex_for_field("(?i)c.che", true),
            Some(RequiredBytes::One(b'h'))
        );
        // Unicode case folding of 's' includes 'S', 's', and '\u{017F}' ('ſ', UTF-8 0xC5 0xBF).
        assert_eq!(
            extract_required_bytes_from_regex("(?i).*s.*"),
            Some(RequiredBytes::Three(b'S', b's', 0xC5))
        );
        assert_eq!(
            extract_required_bytes_from_regex_for_field("(?i).*s.*", true),
            Some(RequiredBytes::Two(b's', 0xC5))
        );
        // Unicode case folding of 'k' includes 'K', 'k', and '\u{212A}' ('K', UTF-8 0xE2 0x84
        // 0xAA).
        assert_eq!(
            extract_required_bytes_from_regex("(?i).*k.*"),
            Some(RequiredBytes::Three(b'K', b'k', 0xE2))
        );
    }

    #[test]
    fn test_extract_required_bytes_optional_and_alternation() {
        assert_eq!(extract_required_bytes_from_regex(".*"), None);
        assert_eq!(extract_required_bytes_from_regex("(foo)?"), None);
        assert_eq!(
            extract_required_bytes_from_regex("(foo)+"),
            Some(RequiredBytes::One(b'o'))
        );
        assert_eq!(
            extract_required_bytes_from_regex("foo|bar"),
            Some(RequiredBytes::Two(b'o', b'r'))
        );
        assert_eq!(extract_required_bytes_from_regex("foo|.*"), None);
        assert_eq!(extract_required_bytes_from_regex("g|h|i|j"), None);
    }
}
