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
use crate::spec::{Datum, PrimitiveLiteral, PrimitiveType};

const NANOSECONDS_PER_MICROSECOND: i64 = 1_000;

/// Hash of a value, mod `N`.
#[derive(Debug)]
pub struct Bucket {
    mod_n: u32,
}

impl Bucket {
    /// Create a bucket transform with `mod_n` buckets.
    pub fn new(mod_n: u32) -> Self {
        Self { mod_n }
    }
}

impl Bucket {
    /// When switch the hash function, we only need to change this function.
    #[doc(hidden)]
    #[inline]
    pub fn hash_bytes(mut v: &[u8]) -> i32 {
        murmur3::murmur3_32(&mut v, 0).unwrap() as i32
    }

    #[doc(hidden)]
    #[inline]
    pub fn hash_int(v: i32) -> i32 {
        Self::hash_long(v as i64)
    }

    #[doc(hidden)]
    #[inline]
    pub fn hash_long(v: i64) -> i32 {
        Self::hash_bytes(v.to_le_bytes().as_slice())
    }

    /// v is days from unix epoch
    #[doc(hidden)]
    #[inline]
    pub fn hash_date(v: i32) -> i32 {
        Self::hash_int(v)
    }

    /// v is microseconds from midnight
    #[doc(hidden)]
    #[inline]
    pub fn hash_time(v: i64) -> i32 {
        Self::hash_long(v)
    }

    /// v is microseconds from unix epoch
    #[doc(hidden)]
    #[inline]
    pub fn hash_timestamp(v: i64) -> i32 {
        Self::hash_long(v)
    }

    #[doc(hidden)]
    #[inline]
    pub fn hash_str(s: &str) -> i32 {
        Self::hash_bytes(s.as_bytes())
    }

    /// Decimal values are hashed using the minimum number of bytes required to hold the unscaled value as a two’s complement big-endian
    /// ref: https://iceberg.apache.org/spec/#appendix-b-32-bit-hash-requirements
    #[doc(hidden)]
    #[inline]
    pub fn hash_decimal(v: i128) -> i32 {
        if v == 0 {
            return Self::hash_bytes(&[0]);
        }

        let bytes = v.to_be_bytes();
        let start = if v > 0 {
            // Positive: skip 0x00 unless next byte would appear negative
            bytes
                .windows(2)
                .position(|w| w[0] != 0x00 || w[1] & 0x80 != 0)
                .unwrap_or(15)
        } else {
            // Negative: skip 0xFF only if next byte stays negative
            bytes
                .windows(2)
                .position(|w| w[0] != 0xFF || w[1] & 0x80 == 0)
                .unwrap_or(15)
        };

        Self::hash_bytes(&bytes[start..])
    }

    /// def bucket_N(x) = (murmur3_x86_32_hash(x) & Integer.MAX_VALUE) % N
    /// ref: https://iceberg.apache.org/spec/#partitioning
    #[doc(hidden)]
    #[inline]
    pub fn bucket_n(&self, v: i32) -> i32 {
        (v & i32::MAX) % (self.mod_n as i32)
    }

    #[doc(hidden)]
    #[inline]
    pub fn bucket_int(&self, v: i32) -> i32 {
        self.bucket_n(Self::hash_int(v))
    }

    #[doc(hidden)]
    #[inline]
    pub fn bucket_long(&self, v: i64) -> i32 {
        self.bucket_n(Self::hash_long(v))
    }

    #[doc(hidden)]
    #[inline]
    pub fn bucket_decimal(&self, v: i128) -> i32 {
        self.bucket_n(Self::hash_decimal(v))
    }

    #[doc(hidden)]
    #[inline]
    pub fn bucket_date(&self, v: i32) -> i32 {
        self.bucket_n(Self::hash_date(v))
    }

    #[doc(hidden)]
    #[inline]
    pub fn bucket_time(&self, v: i64) -> i32 {
        self.bucket_n(Self::hash_time(v))
    }

    #[doc(hidden)]
    #[inline]
    pub fn bucket_timestamp(&self, v: i64) -> i32 {
        self.bucket_n(Self::hash_timestamp(v))
    }

    #[doc(hidden)]
    #[inline]
    pub fn bucket_str(&self, v: &str) -> i32 {
        self.bucket_n(Self::hash_str(v))
    }

    #[doc(hidden)]
    #[inline]
    pub fn bucket_bytes(&self, v: &[u8]) -> i32 {
        self.bucket_n(Self::hash_bytes(v))
    }

    #[doc(hidden)]
    #[inline]
    pub fn nanos_to_micros(v: i64) -> i64 {
        v.div_euclid(NANOSECONDS_PER_MICROSECOND)
    }
}

impl LiteralTransform for Bucket {
    fn transform_literal(&self, input: &Datum) -> crate::Result<Option<Datum>> {
        let val = match (input.data_type(), input.literal()) {
            (PrimitiveType::Int, PrimitiveLiteral::Int(v)) => self.bucket_int(*v),
            (PrimitiveType::Long, PrimitiveLiteral::Long(v)) => self.bucket_long(*v),
            (PrimitiveType::Decimal { .. }, PrimitiveLiteral::Int128(v)) => self.bucket_decimal(*v),
            (PrimitiveType::Date, PrimitiveLiteral::Int(v)) => self.bucket_date(*v),
            (PrimitiveType::Time, PrimitiveLiteral::Long(v)) => self.bucket_time(*v),
            (PrimitiveType::Timestamp, PrimitiveLiteral::Long(v)) => self.bucket_timestamp(*v),
            (PrimitiveType::Timestamptz, PrimitiveLiteral::Long(v)) => self.bucket_timestamp(*v),
            (PrimitiveType::TimestampNs, PrimitiveLiteral::Long(v)) => {
                self.bucket_timestamp(Self::nanos_to_micros(*v))
            }
            (PrimitiveType::TimestamptzNs, PrimitiveLiteral::Long(v)) => {
                self.bucket_timestamp(Self::nanos_to_micros(*v))
            }
            (PrimitiveType::String, PrimitiveLiteral::String(v)) => self.bucket_str(v.as_str()),
            (PrimitiveType::Uuid, PrimitiveLiteral::UInt128(v)) => {
                self.bucket_bytes(uuid::Uuid::from_u128(*v).as_ref())
            }
            (PrimitiveType::Binary, PrimitiveLiteral::Binary(v)) => self.bucket_bytes(v.as_ref()),
            (PrimitiveType::Fixed(_), PrimitiveLiteral::Binary(v)) => self.bucket_bytes(v.as_ref()),
            _ => {
                return Err(crate::Error::new(
                    crate::ErrorKind::FeatureUnsupported,
                    format!(
                        "Unsupported data type for bucket transform: {:?}",
                        input.data_type()
                    ),
                ));
            }
        };
        Ok(Some(Datum::int(val)))
    }
}
