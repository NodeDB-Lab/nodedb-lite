// SPDX-License-Identifier: BUSL-1.1

//! CRDT engine for NodeDB-Lite.
//!
//! Wraps one `nodedb-crdt::CrdtState` (Loro-backed) per collection with:
//! - Delta accumulation: tracks unsent mutations for sync
//! - State persistence: save/load Loro snapshots to `StorageEngine`
//! - Delta persistence: save/load unsent deltas to `StorageEngine`
//! - Vector clock: local version tracking for sync handshake
//! - History compaction: periodic Loro GC to prevent unbounded growth
//! - Local-only mode: with sync disabled, no delta queue, one stored row per
//!   document, and documents rebuilt without history
//!
//! Every mutation on Lite (vector insert, graph edge, document put) flows
//! through this engine. Each stages Loro operations in a private fork, and
//! the fork replaces the live document only after its durable commit. Its
//! deltas then wait to sync to Origin.

mod bound;
mod cell;
mod checkpoint;
mod durability;
mod forget;
mod index_hook;
mod lifecycle;
#[cfg(test)]
mod list_ops;
mod live_ids;
mod local_only;
mod local_plan;
mod local_prepared;
pub(crate) mod local_resync;
pub(crate) mod local_rows;
mod local_store;
mod maintenance;
#[cfg(test)]
mod mutate;
mod pending;
mod persist;
mod prepared;
mod prepared_fork;
mod prepared_import;
#[cfg(all(test, feature = "sql"))]
mod prepared_import_rls_tests;
mod prepared_interval;
mod prepared_native;
mod prepared_open;
mod prepared_persist;
mod prepared_purge;
mod prepared_reject;
mod purge_clear;
mod queue_tracking;
mod read;
mod remote_intent;
mod reserved_fields;
#[cfg(test)]
mod rollback;
mod rotate;
mod row_write;
#[cfg(all(test, feature = "sql"))]
mod snapshot_tests;
mod sync_checkpoint;
#[cfg(all(test, feature = "sql"))]
mod sync_isolation_tests;
#[cfg(all(test, feature = "sql"))]
mod test_support;
pub mod types;

pub(crate) use bound::{BoundPreparedCrdtCommit, PublishedCrdtLease};
pub(crate) use cell::{CrdtPublished, crdt_view, crdt_view_for_collection, crdt_view_with_pin};
pub use checkpoint::{CrdtPersisted, CrdtWrite, CrdtWriteKind, LocalRowWrite};
pub(crate) use durability::PreparedCrdtDurability;
pub use forget::ForgottenCollection;
pub use lifecycle::TrackedImport;
pub use prepared::PreparedCrdtUnit;
pub(crate) use prepared::touch_mark;
pub use prepared_native::CrdtListEdit;
pub use prepared_persist::PreparedCrdtCommit;
pub use remote_intent::PendingRowIntent;
pub(crate) use remote_intent::fold_pending_onto_base;
pub use row_write::CrdtUnitWrite;
pub use sync_checkpoint::{SyncStatePersisted, SyncStateWrite, SyncWriteKind};
pub use types::{CrdtBatchOp, CrdtEngine, CrdtField, CrdtRowOp, CrdtRowWrite, PendingDelta};
