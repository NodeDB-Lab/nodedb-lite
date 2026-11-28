// SPDX-License-Identifier: Apache-2.0
//! Write operations for the columnar engine physical visitor.

mod ops;
mod payload;
mod remove;
mod rows;
mod truncate;

pub(crate) use ops::{InsertParams, delete, insert, update};
pub(crate) use remove::{EndedRow, RowRemovals, delete_rows, row_key};
pub use truncate::truncate;
pub(crate) use truncate::{clear_overlays, truncate_coordinated};
