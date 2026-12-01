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

//! Arrow `RecordBatch` to NDJSON document encoding with Quickwit-compatible binary (base64),
//! UTC timestamp formatting, and strict rejection of non-finite floats.

use std::io::Write;
use std::sync::{Arc, LazyLock, OnceLock};

use anyhow::{Context, bail, ensure};
use arrow_array::cast::AsArray;
use arrow_array::types::{
    ArrowDictionaryKeyType, ArrowPrimitiveType, Float16Type, Float32Type, Float64Type,
};
use arrow_array::{Array, ArrayAccessor, DictionaryArray, RecordBatch, downcast_dictionary_array};
use arrow_json::writer::{
    Encoder, EncoderFactory, EncoderOptions, LineDelimited, NullableEncoder, WriterBuilder,
    make_encoder,
};
use arrow_schema::{ArrowError, DataType, FieldRef};
use base64::display::Base64Display;
use base64::prelude::BASE64_STANDARD;
use bytes::Bytes;

/// Treat naive timestamps as UTC for RFC 3339 parsing; zoned timestamps keep their offset.
const NAIVE_TIMESTAMP_FORMAT: &str = "%Y-%m-%dT%H:%M:%S%.fZ";

/// Quickwit `bytes` fields expect base64, while `arrow-json` writes binary values in hex.
struct Base64Encoder<B>(B);

impl<'a, B: ArrayAccessor<Item = &'a [u8]>> Encoder for Base64Encoder<B> {
    fn encode(&mut self, idx: usize, out: &mut Vec<u8>) {
        let value = Base64Display::new(self.0.value(idx), &BASE64_STANDARD);
        write!(out, "\"{value}\"").expect("writing to a Vec cannot fail");
    }
}

struct ParquetDictionaryEncoder<'a, K: ArrowDictionaryKeyType> {
    array: &'a DictionaryArray<K>,
    values: NullableEncoder<'a>,
}

impl<K: ArrowDictionaryKeyType> Encoder for ParquetDictionaryEncoder<'_, K> {
    fn encode(&mut self, idx: usize, out: &mut Vec<u8>) {
        let key = self.array.key(idx).expect("null keys are not encoded");
        // A valid key can reference a null value, including a struct/list with masked children.
        // Parents usually skip them, since the dictionary is wrapped with its logical nulls.
        if self.values.is_null(key) {
            out.extend_from_slice(b"null");
        } else {
            self.values.encode(key, out);
        }
    }
}

/// `arrow-json` writes non-finite floats as `null`; reject them instead of silently losing values.
struct CheckedFloatEncoder<'a, F> {
    inner: NullableEncoder<'a>,
    is_finite: F,
    field_name: &'a str,
    invalid_field: Arc<OnceLock<String>>,
}

impl<F: Fn(usize) -> bool> Encoder for CheckedFloatEncoder<'_, F> {
    fn encode(&mut self, idx: usize, out: &mut Vec<u8>) {
        // `Encoder::encode` cannot return errors; only encoded (not masked or unused) values are
        // checked and reported via `invalid_field`.
        if !(self.is_finite)(idx) {
            let _ = self.invalid_field.set(self.field_name.to_string());
        }
        self.inner.encode(idx, out);
    }
}

#[derive(Debug, Default)]
struct ParquetEncoderFactory {
    invalid_field: Arc<OnceLock<String>>,
}

// Without our factory, so that primitive float encoders do not recurse into it.
static FLOAT_ENCODER_OPTIONS: LazyLock<EncoderOptions> = LazyLock::new(EncoderOptions::default);

impl EncoderFactory for ParquetEncoderFactory {
    fn make_default_encoder<'a>(
        &self,
        field: &'a FieldRef,
        array: &'a dyn Array,
        options: &'a EncoderOptions,
    ) -> Result<Option<NullableEncoder<'a>>, ArrowError> {
        // Arrow invokes this hook recursively, including for dictionary values and list children.
        let encoder: Box<dyn Encoder> = match array.data_type() {
            DataType::Binary => Box::new(Base64Encoder(array.as_binary::<i32>())),
            DataType::LargeBinary => Box::new(Base64Encoder(array.as_binary::<i64>())),
            DataType::BinaryView => Box::new(Base64Encoder(array.as_binary_view())),
            DataType::FixedSizeBinary(_) => Box::new(Base64Encoder(array.as_fixed_size_binary())),
            DataType::Dictionary(_, _) => downcast_dictionary_array! {
                array => Box::new(ParquetDictionaryEncoder {
                    array,
                    values: make_encoder(field, array.values().as_ref(), options)?,
                }),
                _ => unreachable!("Arrow dictionary keys must be integers"),
            },
            DataType::Float16 => checked_float_encoder::<Float16Type>(
                field,
                array,
                |value| value.is_finite(),
                &self.invalid_field,
            )?,
            DataType::Float32 => checked_float_encoder::<Float32Type>(
                field,
                array,
                |value| value.is_finite(),
                &self.invalid_field,
            )?,
            DataType::Float64 => checked_float_encoder::<Float64Type>(
                field,
                array,
                |value| value.is_finite(),
                &self.invalid_field,
            )?,
            _ => return Ok(None),
        };
        Ok(Some(NullableEncoder::new(encoder, array.logical_nulls())))
    }
}

/// `is_finite` is passed in because Arrow float native types share no common `is_finite` trait.
fn checked_float_encoder<'a, T: ArrowPrimitiveType>(
    field: &'a FieldRef,
    array: &'a dyn Array,
    is_finite: fn(T::Native) -> bool,
    invalid_field: &Arc<OnceLock<String>>,
) -> Result<Box<dyn Encoder + 'a>, ArrowError> {
    let array = array.as_primitive::<T>();
    Ok(Box::new(CheckedFloatEncoder {
        inner: make_encoder(field, array, &FLOAT_ENCODER_OPTIONS)?,
        is_finite: move |idx| is_finite(array.value(idx)),
        field_name: field.name(),
        invalid_field: invalid_field.clone(),
    }))
}

/// Encodes one JSON document per row; returned slices share a single underlying buffer.
pub(super) fn record_batch_to_ndjson_docs(
    record_batch: &RecordBatch,
) -> anyhow::Result<Vec<Bytes>> {
    let encoder_factory = Arc::new(ParquetEncoderFactory::default());
    let mut writer = WriterBuilder::new()
        .with_explicit_nulls(false)
        .with_timestamp_format(NAIVE_TIMESTAMP_FORMAT.to_string())
        .with_encoder_factory(encoder_factory.clone())
        .build::<_, LineDelimited>(Vec::new());
    writer
        .write(record_batch)
        .context("failed to encode Parquet rows as JSON")?;
    if let Some(field_name) = encoder_factory.invalid_field.get() {
        bail!("non-finite float in Parquet field `{field_name}` cannot be represented as JSON");
    }
    writer
        .finish()
        .context("failed to encode Parquet rows as JSON")?;
    let buffer = Bytes::from(writer.into_inner());

    // `arrow-json` escapes string newlines, so every raw newline separates documents.
    let mut docs = Vec::with_capacity(record_batch.num_rows());
    let mut line_start = 0;
    for (newline_pos, _) in buffer
        .iter()
        .enumerate()
        .filter(|(_, byte)| **byte == b'\n')
    {
        docs.push(buffer.slice(line_start..newline_pos));
        line_start = newline_pos + 1;
    }
    ensure!(
        line_start == buffer.len() && docs.len() == record_batch.num_rows(),
        "JSON encoding of {} Parquet rows produced {} lines",
        record_batch.num_rows(),
        docs.len()
    );
    Ok(docs)
}
