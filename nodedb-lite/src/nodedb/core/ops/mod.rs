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
mod ttl_sweep;

pub(crate) use memory_engines::check_write_pressure;

#[cfg(all(test, feature = "columnar", feature = "vector"))]
mod columnar_derived_tests;
#[cfg(all(
    test,
    not(target_arch = "wasm32"),
    feature = "columnar",
    feature = "sql"
))]
mod columnar_outbound_tests;
#[cfg(all(
    test,
    feature = "sql",
    feature = "vector",
    feature = "fts",
    feature = "spatial",
    feature = "columnar"
))]
mod derived_sources_tests;
#[cfg(all(test, feature = "sql"))]
mod reject_history_tests;
#[cfg(all(test, feature = "sql"))]
mod remote_history_tests;
#[cfg(all(test, feature = "sql", feature = "graph"))]
mod remote_import_tests;
#[cfg(all(test, feature = "sql", feature = "graph"))]
mod remote_sync_70_71_tests;
#[cfg(all(test, feature = "sql"))]
mod remote_valid_time_tests;
#[cfg(all(test, not(target_arch = "wasm32"), feature = "vector"))]
mod strict_derived_tests;
#[cfg(all(test, not(target_arch = "wasm32"), feature = "sync"))]
mod sync_tests;
