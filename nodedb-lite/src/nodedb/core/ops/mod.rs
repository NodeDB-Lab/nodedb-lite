// SPDX-License-Identifier: Apache-2.0

//! `NodeDbLite` runtime methods: index helpers, engine accessors, and CRDT ops.

mod columnar_rows;
mod crdt;
mod indexed_crud;
mod memory_engines;
mod peer_identity;
mod spatial;
mod text_index;
#[cfg(not(target_arch = "wasm32"))]
mod timeseries;

pub(crate) use memory_engines::check_write_pressure;

#[cfg(test)]
mod columnar_derived_tests;
#[cfg(all(test, not(target_arch = "wasm32")))]
mod columnar_outbound_tests;
#[cfg(test)]
mod derived_sources_tests;
#[cfg(test)]
mod reject_history_tests;
#[cfg(test)]
mod remote_history_tests;
#[cfg(test)]
mod remote_import_tests;
#[cfg(test)]
mod remote_valid_time_tests;
#[cfg(all(test, not(target_arch = "wasm32")))]
mod strict_derived_tests;
#[cfg(all(test, not(target_arch = "wasm32"), feature = "sync"))]
mod sync_tests;
