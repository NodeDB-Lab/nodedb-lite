// SPDX-License-Identifier: Apache-2.0

//! Graph edge writes that apply as one unit: every edge lands, or none does.

#[cfg(feature = "sql")]
mod block;
mod check;
#[cfg(feature = "sql")]
mod delete;
mod gate;
#[cfg(feature = "sql")]
mod handles;
#[cfg(all(test, feature = "sql"))]
pub(crate) mod history_fault;
mod insert;
#[cfg(feature = "sql")]
mod labels;
#[cfg(feature = "sql")]
mod pending;
#[cfg(feature = "sql")]
mod publication;
mod remote;

#[cfg(feature = "sql")]
pub(crate) use block::apply_block_passes;
pub(crate) use check::check_edge_count;
#[cfg(feature = "sql")]
pub(crate) use delete::delete_edges;
pub(crate) use gate::{EdgeWriteGates, EdgeWriteGuard};
#[cfg(feature = "sql")]
pub(crate) use handles::EdgeUnitHandles;
pub(crate) use insert::EdgeInsert;
#[cfg(feature = "sql")]
pub(crate) use insert::insert_edges;
#[cfg(feature = "sql")]
pub(crate) use labels::write_node_labels;
pub(crate) use remote::{check_remote_edge_key, remote_edge_prior};

#[cfg(all(test, feature = "sql"))]
mod prepared_block_tests;
#[cfg(all(test, feature = "sql"))]
mod prepared_tests;
