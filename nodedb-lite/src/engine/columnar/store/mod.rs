// SPDX-License-Identifier: Apache-2.0

//! Columnar engine for Lite: manages per-collection memtables, segments,
//! delete bitmaps, and PK indexes against the StorageEngine.
//!
//! Segments are stored in the `Columnar` namespace as:
//! - `{collection}:seg:{segment_id}` — segment bytes
//! - `{collection}:state` — the mutation engine snapshot: memtable, indexes,
//!   delete bitmaps, row version stamps, and version chains
//! - `{collection}:meta` — segment metadata (list of segment IDs + row counts)
//!
//! Schemas are stored in the `Meta` namespace as `columnar_schema:{collection}`.
//!
//! Every write stamps a system-time ordinal. A row a write ends stays as
//! history until a version purge removes it.
//!
//! All public methods take `&self`. The collection map lives behind an
//! `RwLock`; each collection's mutable state lives behind an inner
//! `std::sync::Mutex` that is only ever held briefly and never across `.await`.

mod checked_insert;
mod compact;
mod decode;
mod flush;
mod identity;
#[cfg(test)]
mod identity_tests;
mod lifecycle;
#[cfg(test)]
mod mutate;
mod persist;
mod prepared;
mod prepared_delete;
mod prepared_outbound;
mod prepared_rows;
#[cfg(test)]
mod prepared_rows_tests;
#[cfg(test)]
mod prepared_tests;
mod read;
mod removal;
mod reserved_cells;
mod schema;
mod schema_witness;
#[cfg(test)]
mod schema_witness_tests;
#[cfg(test)]
mod segment_test_storage;
mod segments;
#[cfg(all(test, not(target_arch = "wasm32")))]
mod snapshot_tests;
mod state;
mod upsert;
mod upsert_batch;
#[cfg(test)]
mod upsert_batch_tests;
mod upsert_lookup;
#[cfg(test)]
mod upsert_temporal_tests;

pub use compact::MaintenanceOutcome;
pub(crate) use prepared::{ColumnarRowEffect, PreparedColumnarMutation};
pub use read::VersionedRow;
pub(super) use segments::remove_segment_bytes;
pub use state::ColumnarEngine;
pub(crate) use state::{CollectionMap, CollectionState};

pub(crate) use identity::{key_of_row, storage_id_for_encoded_key};
