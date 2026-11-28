// SPDX-License-Identifier: Apache-2.0
//! Write operations for the columnar engine physical visitor.

mod commit;
mod derived;
mod ops;
mod payload;
mod remove;
mod replace;
mod rows;
mod truncate;

pub(crate) use commit::{SourceParts, commit_derived};
pub(crate) use derived::{RowChange, RowDerived, RowImage, observed_priors};
pub(crate) use ops::{InsertParams, delete, insert, update};
pub(crate) use remove::{delete_rows, row_key};
pub(crate) use replace::{Replacement, replace_rows};
pub use truncate::truncate;
pub(crate) use truncate::{clear_overlays, truncate_coordinated};
