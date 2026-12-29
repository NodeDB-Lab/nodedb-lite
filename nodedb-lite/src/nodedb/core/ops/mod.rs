// SPDX-License-Identifier: Apache-2.0

//! `NodeDbLite` runtime methods: index helpers, engine accessors, and CRDT ops.

#[cfg(feature = "columnar")]
mod columnar_rows;
mod crdt;
#[cfg(feature = "sql")]
mod indexed_crud;
mod memory_engines;
mod peer_identity;
#[cfg(feature = "spatial")]
mod spatial;
#[cfg(feature = "fts")]
mod text_index;
#[cfg(all(not(target_arch = "wasm32"), feature = "sql"))]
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
