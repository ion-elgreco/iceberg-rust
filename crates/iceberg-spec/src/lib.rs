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

//! The Apache Iceberg table format without I/O: table and view metadata, schemas,
//! partition specs, manifests, manifest lists, expressions and partition transforms.
//!
//! This crate reads and writes the format from and to bytes. It does not depend on
//! Arrow, Parquet, an async runtime or a storage layer; the `iceberg` crate adds those.

#![deny(missing_docs)]

#[macro_use]
extern crate derive_builder;
// `iceberg-property-macro` generates `::iceberg::` paths.
extern crate self as iceberg;

/// Error types.
pub mod error;
pub use error::{CommitErrorKind, Error, ErrorKind, Result};

#[doc(hidden)]
pub mod avro;
pub mod catalog;
pub use catalog::{NamespaceIdent, TableCreation, TableUpdate, ViewCreation, ViewUpdate};
pub mod compression;
pub mod encryption;
pub mod expr;
pub mod metadata_columns;
pub mod partitioning;
pub mod spec;
pub mod transform;
pub mod util;
