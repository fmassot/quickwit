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

use std::collections::HashMap;
use std::sync::{Arc, RwLock};

use tantivy::schema::{Field, FieldType, Schema as TantivySchema};
use tantivy::tokenizer::{
    LowerCaser, RawTokenizer, RemoveLongFilter, TextAnalyzer,
    TokenizerManager as TantivyTokenizerManager,
};

use crate::DEFAULT_REMOVE_TOKEN_LENGTH;

pub const RAW_TOKENIZER_NAME: &str = "raw";
const LOWERCASE_TOKENIZER_NAME: &str = "lowercase";
const RAW_LOWERCASE_TOKENIZER_NAME: &str = "raw_lowercase";

#[derive(Clone, Copy, Debug)]
struct TokenizerCaseProps {
    does_lowercasing: bool,
    /// `true` iff every indexed token emitted by this tokenizer is guaranteed free of ASCII
    /// uppercase bytes (`b'A'..=b'Z'`, `0x41..=0x5A`).
    ///
    /// Note: this differs from `does_lowercasing` when a filter such as `AsciiFoldingFilter` runs
    /// *after* `LowerCaser`, because `AsciiFoldingFilter` folds Unicode small capitals (e.g.
    /// `U+1D00 'ᴀ'`, which `LowerCaser` leaves unchanged) into ASCII uppercase `"A"`.
    guarantees_no_ascii_uppercase: bool,
}

#[derive(Clone)]
pub struct TokenizerManager {
    inner: TantivyTokenizerManager,
    case_props: Arc<RwLock<HashMap<String, TokenizerCaseProps>>>,
}

impl TokenizerManager {
    /// Creates an empty tokenizer manager.
    pub fn new() -> Self {
        let this = Self {
            inner: TantivyTokenizerManager::new(),
            case_props: Arc::new(RwLock::new(HashMap::new())),
        };

        // in practice these will almost always be overridden in
        // create_default_quickwit_tokenizer_manager()
        let raw_tokenizer = TextAnalyzer::builder(RawTokenizer::default())
            .filter(RemoveLongFilter::limit(DEFAULT_REMOVE_TOKEN_LENGTH))
            .build();
        this.register(RAW_TOKENIZER_NAME, raw_tokenizer, false);
        let raw_tokenizer = TextAnalyzer::builder(RawTokenizer::default())
            .filter(LowerCaser)
            .filter(RemoveLongFilter::limit(DEFAULT_REMOVE_TOKEN_LENGTH))
            .build();
        this.register(RAW_LOWERCASE_TOKENIZER_NAME, raw_tokenizer, true);
        let lower_case_tokenizer = TextAnalyzer::builder(RawTokenizer::default())
            .filter(LowerCaser)
            .filter(RemoveLongFilter::limit(DEFAULT_REMOVE_TOKEN_LENGTH))
            .build();
        this.register(LOWERCASE_TOKENIZER_NAME, lower_case_tokenizer, true);

        this
    }

    /// Registers a new tokenizer associated with a given name.
    pub fn register<T>(&self, tokenizer_name: &str, tokenizer: T, does_lowercasing: bool)
    where TextAnalyzer: From<T> {
        self.register_with_ascii_uppercase_guarantee(
            tokenizer_name,
            tokenizer,
            does_lowercasing,
            does_lowercasing,
        );
    }

    /// Registers a tokenizer with an explicit `guarantees_no_ascii_uppercase` contract.
    ///
    /// Pass `guarantees_no_ascii_uppercase = false` when a filter running after `LowerCaser`
    /// (such as `AsciiFoldingFilter`) can emit `b'A'..=b'Z'`.
    pub fn register_with_ascii_uppercase_guarantee<T>(
        &self,
        tokenizer_name: &str,
        tokenizer: T,
        does_lowercasing: bool,
        guarantees_no_ascii_uppercase: bool,
    ) where
        TextAnalyzer: From<T>,
    {
        self.inner.register(tokenizer_name, tokenizer);
        self.case_props.write().unwrap().insert(
            tokenizer_name.to_string(),
            TokenizerCaseProps {
                does_lowercasing,
                guarantees_no_ascii_uppercase,
            },
        );
    }

    /// Accessing a tokenizer given its name.
    pub fn get_tokenizer(&self, tokenizer_name: &str) -> Option<TextAnalyzer> {
        self.inner.get(tokenizer_name)
    }

    /// Query whether a given tokenizer does lowercasing
    pub fn get_normalizer(&self, tokenizer_name: &str) -> Option<TextAnalyzer> {
        let does_lowercasing = self.tokenizer_does_lowercasing(tokenizer_name)?;
        let analyzer = if does_lowercasing {
            RAW_LOWERCASE_TOKENIZER_NAME
        } else {
            RAW_TOKENIZER_NAME
        };
        self.get_tokenizer(analyzer)
    }

    /// Returns whether the given tokenizer lowercases its output.
    /// Returns `None` if the tokenizer is not registered.
    pub fn tokenizer_does_lowercasing(&self, tokenizer_name: &str) -> Option<bool> {
        self.case_props
            .read()
            .unwrap()
            .get(tokenizer_name)
            .map(|props| props.does_lowercasing)
    }

    /// Returns whether the given tokenizer guarantees that emitted tokens never contain ASCII
    /// uppercase bytes (`b'A'..=b'Z'`).
    pub fn tokenizer_guarantees_no_ascii_uppercase(&self, tokenizer_name: &str) -> Option<bool> {
        self.case_props
            .read()
            .unwrap()
            .get(tokenizer_name)
            .map(|props| props.guarantees_no_ascii_uppercase)
    }

    /// Returns `true` when `field`'s text tokenizer guarantees that indexed string values never
    /// contain ASCII uppercase bytes (`b'A'..=b'Z'`).
    ///
    /// For `FieldType::JsonObject`, callers must still match any JSON path prefix case-sensitively
    /// before applying ASCII-uppercase rejection to the post-prefix string value.
    pub fn field_guarantees_no_ascii_uppercase(
        &self,
        schema: &TantivySchema,
        field: Field,
    ) -> bool {
        let tokenizer_name = match schema.get_field_entry(field).field_type() {
            FieldType::Str(text_options) => text_options
                .get_indexing_options()
                .map(|opts| opts.tokenizer()),
            FieldType::JsonObject(json_options) => json_options
                .get_text_indexing_options()
                .map(|opts| opts.tokenizer()),
            _ => None,
        };
        tokenizer_name
            .and_then(|name| self.tokenizer_guarantees_no_ascii_uppercase(name))
            .unwrap_or(false)
    }

    /// Get the inner TokenizerManager
    pub fn tantivy_manager(&self) -> &TantivyTokenizerManager {
        &self.inner
    }
}

impl Default for TokenizerManager {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use crate::tokenizers::create_default_quickwit_tokenizer_manager;

    #[test]
    fn test_tokenizer_does_lowercasing() {
        let tokenizer_manager = create_default_quickwit_tokenizer_manager();

        assert_eq!(
            tokenizer_manager.tokenizer_does_lowercasing("raw_lowercase"),
            Some(true)
        );
        assert_eq!(
            tokenizer_manager.tokenizer_does_lowercasing("default"),
            Some(true)
        );
        assert_eq!(
            tokenizer_manager.tokenizer_does_lowercasing("lowercase"),
            Some(true)
        );
        assert_eq!(
            tokenizer_manager.tokenizer_does_lowercasing("raw"),
            Some(false)
        );
        assert_eq!(
            tokenizer_manager.tokenizer_does_lowercasing("nonexistent"),
            None
        );
        assert_eq!(
            tokenizer_manager.tokenizer_guarantees_no_ascii_uppercase("default"),
            Some(true)
        );
        assert_eq!(
            tokenizer_manager.tokenizer_guarantees_no_ascii_uppercase("raw"),
            Some(false)
        );
        // `source_code_*` runs `AsciiFoldingFilter` after `LowerCaser`, which can fold U+1D00 'ᴀ'
        // into ASCII uppercase "A".
        assert_eq!(
            tokenizer_manager.tokenizer_guarantees_no_ascii_uppercase("source_code_default"),
            Some(false)
        );
        assert_eq!(
            tokenizer_manager.tokenizer_guarantees_no_ascii_uppercase("source_code_with_hex"),
            Some(false)
        );
    }
}
