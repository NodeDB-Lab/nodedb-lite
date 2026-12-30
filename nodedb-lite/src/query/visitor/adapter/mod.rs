// SPDX-License-Identifier: Apache-2.0

//! `PlanVisitor` impl for Lite — split by concern across submodules.
//!
//! - `visitor`        — `LiteVisitor` struct and the `PlanVisitor` trait impl
//!   (all method bodies delegate; adding a new SqlPlan variant is a hard
//!   compile error here).
//! - `basic`          — direct engine CRUD lowerings (scan, point_get, insert,
//!   upsert, update, delete, constant_result).
//! - `vector_search`  — `vector_search` lowering + array prefilter resolution.
//! - `vector_rows`    — the rows a vector search judges and names its hits by.
//! - `text_search`    — `text_search` lowering (FtsQuery → TextOp dispatch).

mod basic;
mod text_search;
#[cfg(feature = "vector")]
mod vector_rows;
#[cfg(feature = "vector")]
mod vector_search;
mod visitor;

pub(in crate::query::visitor) use basic::lower_scan;
pub(crate) use visitor::{LiteFut, LiteVisitor};
