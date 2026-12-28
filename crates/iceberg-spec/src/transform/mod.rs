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

//! Partition transforms applied to single values.

use std::fmt::Debug;

use crate::spec::{Datum, Transform};
use crate::{Error, ErrorKind, Result};

mod bucket;
mod identity;
mod temporal;
mod truncate;
mod void;

pub use bucket::Bucket;
pub use identity::Identity;
pub use temporal::{Day, Hour, Month, Year};
pub use truncate::Truncate;
pub use void::Void;

/// A partition transform applied to one value.
pub trait LiteralTransform: Send + Sync + Debug {
    /// transform_literal will take an input literal and transform it into a new literal.
    fn transform_literal(&self, input: &Datum) -> Result<Option<Datum>>;
    /// A thin wrapper around `transform_literal`
    /// to return an error even when it's `None`.
    fn transform_literal_result(&self, input: &Datum) -> Result<Datum> {
        self.transform_literal(input)?.ok_or_else(|| {
            Error::new(
                ErrorKind::Unexpected,
                format!("Returns 'None' for literal {input}"),
            )
        })
    }
}

/// BoxedLiteralTransform is a boxed trait object of LiteralTransform.
pub type BoxedLiteralTransform = Box<dyn LiteralTransform>;

/// create_literal_transform creates the transform that `transform` names.
pub fn create_literal_transform(transform: &Transform) -> Result<BoxedLiteralTransform> {
    match transform {
        Transform::Identity => Ok(Box::new(Identity {})),
        Transform::Void => Ok(Box::new(Void {})),
        Transform::Year => Ok(Box::new(Year {})),
        Transform::Month => Ok(Box::new(Month {})),
        Transform::Day => Ok(Box::new(Day {})),
        Transform::Hour => Ok(Box::new(Hour {})),
        Transform::Bucket(mod_n) => Ok(Box::new(Bucket::new(*mod_n))),
        Transform::Truncate(width) => Ok(Box::new(Truncate::new(*width))),
        Transform::Unknown => Err(Error::new(
            ErrorKind::FeatureUnsupported,
            "Transform Unknown is not implemented",
        )),
    }
}
