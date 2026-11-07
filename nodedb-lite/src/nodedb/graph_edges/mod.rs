// SPDX-License-Identifier: Apache-2.0

//! Graph edge writes that apply as one unit: every edge lands, or none does.

mod check;
mod delete;
mod gate;
mod insert;
mod revert;

pub(crate) use check::check_edge_count;
pub(crate) use gate::EdgeWriteGates;
pub(crate) use insert::EdgeInsert;
