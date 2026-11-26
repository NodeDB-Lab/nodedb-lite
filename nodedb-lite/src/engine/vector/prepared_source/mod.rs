// SPDX-License-Identifier: Apache-2.0
mod group;
mod lease;
mod memory;
mod participant;
mod publish;
pub(in crate::engine::vector) mod restore;
mod row_columns;
mod rows;
mod types;
pub(crate) use group::{PreparedVectorGroup, index_configured};
pub(crate) use lease::VectorPreparationLease;
pub(crate) use memory::{RetainedVectorMemory, retain_compacted};
pub(crate) use participant::PreparedVectorSource;
pub(crate) use row_columns::{
    RowVectorChange, has_vector_column, stage_row_vector_change, stage_row_vectors, vector_value,
};
pub(crate) use types::VectorSourceMutation;

#[cfg(test)]
mod tests;
