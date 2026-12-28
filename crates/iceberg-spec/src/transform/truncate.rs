// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

use super::LiteralTransform;
use crate::Error;
use crate::error::invalid_data;
use crate::spec::{Datum, PrimitiveLiteral, PrimitiveType};

/// Truncate a value to a width.
#[derive(Debug)]
pub struct Truncate {
    width: u32,
}

impl Truncate {
    /// The width values are truncated to.
    #[doc(hidden)]
    pub fn width(&self) -> u32 {
        self.width
    }

    /// Create a truncate transform of `width`.
    pub fn new(width: u32) -> Self {
        Self { width }
    }

    #[doc(hidden)]
    #[inline]
    pub fn truncate_str(s: &str, width: usize) -> &str {
        match s.char_indices().nth(width) {
            None => s,
            Some((idx, _)) => &s[..idx],
        }
    }

    #[doc(hidden)]
    #[inline]
    pub fn truncate_binary(s: &[u8], width: usize) -> &[u8] {
        if s.len() > width { &s[0..width] } else { s }
    }

    #[doc(hidden)]
    #[inline]
    pub fn truncate_i32(v: i32, width: i32) -> i32 {
        // The spec requires a non-negative remainder, which `rem_euclid` computes without
        // overflow. Only the subtraction can overflow, when the result is below `i32::MIN`.
        // The spec doesn't cover that case, so wrap as Java's `TruncateUtil` does.
        // The wrapped result isn't order-preserving, which truncate projection assumes.
        v.wrapping_sub(v.rem_euclid(width))
    }

    #[doc(hidden)]
    #[inline]
    pub fn truncate_i64(v: i64, width: i64) -> i64 {
        // See `truncate_i32`.
        v.wrapping_sub(v.rem_euclid(width))
    }

    #[doc(hidden)]
    #[inline]
    pub fn truncate_decimal_i128(v: i128, width: i128) -> i128 {
        // Only mantissas outside the 38-digit decimal range can wrap. Java's `truncateDecimal`
        // uses `BigInteger`, so there is no Java result to match and the wrap only avoids a panic.
        v.wrapping_sub(v.rem_euclid(width))
    }
}

impl LiteralTransform for Truncate {
    fn transform_literal(&self, input: &Datum) -> crate::Result<Option<Datum>> {
        match input.literal() {
            PrimitiveLiteral::Int(v) => Ok(Some({
                let width: i32 = self.width.try_into().map_err(|_| {
                    invalid_data!("width is failed to convert to i32 when truncate Int32Array")
                })?;
                Datum::int(Self::truncate_i32(*v, width))
            })),
            PrimitiveLiteral::Long(v) => Ok(Some({
                let width = self.width as i64;
                Datum::long(Self::truncate_i64(*v, width))
            })),
            PrimitiveLiteral::Int128(v) => Ok(Some({
                let width = self.width as i128;
                input.with_decimal_mantissa(Self::truncate_decimal_i128(*v, width))?
            })),
            PrimitiveLiteral::String(v) => Ok(Some({
                let len = self.width as usize;
                Datum::string(Self::truncate_str(v, len).to_string())
            })),
            // Fixed shares this literal variant with Binary but does not support truncate.
            PrimitiveLiteral::Binary(v) if matches!(input.data_type(), PrimitiveType::Binary) => {
                Ok(Some(Datum::binary(
                    Self::truncate_binary(v, self.width as usize)
                        .iter()
                        .copied(),
                )))
            }
            _ => Err(Error::new(
                crate::ErrorKind::FeatureUnsupported,
                format!(
                    "Unsupported data type for truncate transform: {:?}",
                    input.data_type()
                ),
            )),
        }
    }
}
