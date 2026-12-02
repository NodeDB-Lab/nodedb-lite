// SPDX-License-Identifier: Apache-2.0
//! Document writes with shared text mutation admission.
mod batch;
mod bulk_delete;
mod bulk_update;
mod delete;
mod insert;
mod predicate;
mod truncate;
mod update;
mod upsert;
pub use batch::batch_insert;
pub use bulk_delete::bulk_delete;
pub use bulk_update::bulk_update;
pub use delete::point_delete;
pub use insert::{point_insert, point_put};
pub(super) use nodedb_physical::physical_plan::document::types::UpdateValue;
pub use truncate::truncate;
pub(crate) use truncate::truncate_coordinated;
pub use update::point_update;
pub use upsert::upsert;

pub(crate) use predicate::{PredicateMutation, PredicateWrite, execute_predicate_coordinated};
