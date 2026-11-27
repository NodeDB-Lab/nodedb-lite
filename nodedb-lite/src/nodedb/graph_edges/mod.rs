// SPDX-License-Identifier: Apache-2.0

//! Graph edge writes that apply as one unit: every edge lands, or none does.

mod block;
mod check;
mod delete;
mod gate;
mod handles;
#[cfg(test)]
pub(crate) mod history_fault;
mod insert;
mod pending;
mod publication;

pub(crate) use block::apply_block_passes;
pub(crate) use check::check_edge_count;
pub(crate) use delete::delete_edges;
pub(crate) use gate::{EdgeWriteGates, EdgeWriteGuard};
pub(crate) use handles::EdgeUnitHandles;
pub(crate) use insert::{EdgeInsert, insert_edges};

#[cfg(test)]
mod prepared_tests;
