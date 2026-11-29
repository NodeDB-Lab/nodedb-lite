// SPDX-License-Identifier: Apache-2.0
//! Document set operations with shared text mutation admission.
mod actions;
mod copy;
mod join;
mod join_source;
mod materialize;
mod merge;
mod planning;
mod source;
pub use copy::insert_select;
pub use join::update_from_join;
pub(crate) use join::{JoinRows, plan_join_rows};
pub(in crate::query) use join_source::JoinSource;
pub use materialize::materialize_scan;
pub use merge::merge;
use nodedb_physical::physical_plan::document::types::UpdateValue;
pub(crate) use source::DocumentJoin;
#[cfg(test)]
pub(in crate::query) use source::{collect_ids_pub, fetch_document_value_pub};

pub(in crate::query) use source::documents_at_scope as read_documents;

pub(in crate::query) use planning::{MergeRows, plan_merge_rows};
