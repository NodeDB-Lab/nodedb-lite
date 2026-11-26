// SPDX-License-Identifier: BUSL-1.1

//! CRDT engine for NodeDB-Lite.
//!
//! Wraps one `nodedb-crdt::CrdtState` (Loro-backed) per collection with:
//! - Delta accumulation: tracks unsent mutations for sync
//! - State persistence: save/load Loro snapshots to `StorageEngine`
//! - Delta persistence: save/load unsent deltas to `StorageEngine`
//! - Vector clock: local version tracking for sync handshake
//! - History compaction: periodic Loro GC to prevent unbounded growth
//!
//! Every mutation on Lite (vector insert, graph edge, document put) flows
//! through this engine. It wraps each as a Loro operation, generating a
//! delta that will eventually sync to Origin.

mod bound;
mod checkpoint;
mod deferred;
mod durability;
mod forget;
mod index_hook;
mod lifecycle;
mod list_ops;
mod live_ids;
mod maintenance;
mod mutate;
mod pending;
mod persist;
mod prepared;
mod prepared_fork;
mod prepared_import;
mod prepared_interval;
mod prepared_persist;
mod prepared_reject;
mod queue_tracking;
mod read;
mod reserved_fields;
mod rollback;
mod rotate;
mod row_write;
pub mod types;

pub(crate) use bound::{BoundPreparedCrdtCommit, PublishedCrdtLease};
pub use checkpoint::{CrdtPersisted, CrdtWrite, CrdtWriteKind};
pub use forget::ForgottenCollection;
pub use lifecycle::TrackedImport;
pub use prepared::PreparedCrdtUnit;
pub use prepared_persist::PreparedCrdtCommit;
pub use row_write::CrdtUnitWrite;
pub use types::{CrdtBatchOp, CrdtEngine, CrdtField, CrdtRowOp, CrdtRowWrite, PendingDelta};
