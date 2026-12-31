// SPDX-License-Identifier: BUSL-1.1

//! CrdtEngine type definitions: the engine struct, its pending-delta
//! record, field aliases, and storage key constants.

use std::collections::HashMap;
use std::sync::atomic::AtomicU64;
use std::sync::{Arc, Mutex, OnceLock, Weak};

use loro::LoroValue;

use super::cell::{CrdtCell, CrdtPublished};
use crate::storage::snapshot::SnapshotCore;

/// A single field in a CRDT operation: `(field_name, value)`.
pub type CrdtField<'a> = (&'a str, LoroValue);

/// A batch CRDT operation: `(collection, doc_id, fields)`.
pub type CrdtBatchOp<'a> = (&'a str, &'a str, &'a [CrdtField<'a>]);

/// How one row write in a mixed batch applies its fields.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CrdtRowWrite {
    /// Replace the row's scalar fields with exactly these, as `upsert` does.
    Upsert,
    /// Merge these fields into the row and keep the rest, as `set_fields` does.
    SetFields,
}

/// One row write in a mixed batch: `(mode, collection, doc_id, fields)`.
pub type CrdtRowOp<'a> = (CrdtRowWrite, &'a str, &'a str, &'a [CrdtField<'a>]);

/// Key prefix for delta blobs in the `Crdt` namespace.
pub(super) const DELTA_KEY_PREFIX: &[u8] = b"delta:";
/// Key prefix for per-collection Loro snapshots in the `LoroState` namespace.
///
/// Each collection owns its own Loro document, so each gets its own entry:
/// `loro_snapshot:<collection>`.
pub(super) const SNAPSHOT_KEY: &[u8] = b"loro_snapshot:";
/// Key prefix for the incremental updates written on top of a collection's
/// snapshot in the `LoroState` namespace: `loro_delta:<collection>:<seq>`.
///
/// Distinct from [`DELTA_KEY_PREFIX`], which holds the unsent-to-Origin sync
/// queue. These entries are durability, not sync: they are replayed on open
/// and deleted when the base snapshot that contains them is rewritten,
/// whereas a sync delta is deleted when Origin acknowledges it.
pub(super) const STATE_DELTA_KEY: &[u8] = b"loro_delta:";
/// Key prefix for per-collection sync-authoring Loro snapshots in `LoroState`:
/// `sync_snapshot:<collection>`.
pub(super) const SYNC_SNAPSHOT_KEY: &[u8] = b"sync_snapshot:";
/// Key prefix for incremental updates on top of a collection's sync-authoring
/// snapshot in `LoroState`: `sync_delta:<collection>:<seq>`.
pub(super) const SYNC_STATE_DELTA_KEY: &[u8] = b"sync_delta:";
/// Key for the vector clock in the `Meta` namespace.
pub(super) const VCLOCK_KEY: &[u8] = b"vector_clock";

/// Rewrite a collection's base snapshot once its accumulated updates reach
/// this fraction of it — a ratio, so the bound holds at any collection size.
///
/// Restore replays every update written since the base, so this also bounds
/// the replay: open costs the base plus at most this fraction again.
pub(super) const DELTA_CHECKPOINT_RATIO: usize = 4;
/// Never rewrite the base for less than this many accumulated update bytes.
///
/// A fraction of a small document is a few hundred bytes, which would restore
/// the full-rewrite-per-flush behaviour for precisely the collections where
/// incremental writes cost least.
pub(super) const DELTA_CHECKPOINT_MIN_BYTES: usize = 64 * 1024;

/// Key prefix for the marker of a collection stored as rows in the
/// `LoroState` namespace: `local_collection:<collection>`.
///
/// The marker keeps a collection with no rows present across reopen.
pub(super) const LOCAL_COLLECTION_KEY: &[u8] = b"local_collection:";
/// Key prefix for one document stored as a row in the `LoroState`
/// namespace: `local_row:<collection length u32 BE><collection><doc id>`.
pub(super) const LOCAL_ROW_KEY: &[u8] = b"local_row:";
/// Key prefix for the Lamport floor of a collection stored as rows in the
/// `LoroState` namespace: `local_lamport:<collection>`, a u32 little-endian.
///
/// The floor is one past the highest Lamport timestamp the collection held
/// when it left sync mode. Documents rebuilt for sync author above it.
pub(super) const LOCAL_LAMPORT_KEY: &[u8] = b"local_lamport:";
/// Collection-map key of the scratch text that raises a rebuilt document's
/// Lamport timestamp. It is deleted in the same rebuild, so it is never a row.
pub(super) const LAMPORT_PAD_KEY: &str = "\u{0}lamport_floor";
/// Rebuild a local-only document once its operations since the last rebuild
/// reach the count the rebuild left, and never below this count.
pub(super) const LOCAL_REBUILD_MIN_OPS: i32 = 4096;

/// CRDT engine for edge devices.
///
/// `NodeDbLite` serializes access through its shared engine mutex.
pub struct CrdtEngine {
    pub(super) preparation_leases: HashMap<String, std::sync::Weak<()>>,
    pub(super) persistence_revisions: HashMap<String, u64>,
    /// This device's base peer ID. Each collection's document derives its own
    /// Loro peer ID from it (see `CrdtEngine::collection_peer_id`).
    pub(super) peer_id: u64,
    /// One Loro document per collection.
    ///
    /// A delta must be self-contained: the receiver stores documents per
    /// collection, so it can only apply operations whose causal predecessors
    /// live in that same collection's document. With a single shared oplog,
    /// a delta exported for collection `A` causally depends on whatever was
    /// written to collection `B` in between — predecessors the receiver never
    /// gets, leaving the row permanently unapplied. Partitioning the oplog by
    /// collection makes every exported slice causally complete on its own.
    ///
    /// `BTreeMap` so `collection_names()` and snapshot export are
    /// deterministic across runs. Each collection wraps its `CrdtState` in an
    /// `Arc<CrdtCell>` so snapshots capture immutable collection states via CoW.
    pub(in crate::engine::crdt) states: std::collections::BTreeMap<String, Arc<CrdtCell>>,
    /// Sync-authoring Loro document per collection. Holds only `sync = true`
    /// mutations authored under `collection_peer_id(peer_id, collection)` and
    /// Origin-synced remote CRDT deltas (`prepare_remote_import`). Isolated
    /// from `sync = false` writes so unexported operations never enter the
    /// causal dependency graph of outbound sync deltas.
    pub(in crate::engine::crdt) sync_states: std::collections::BTreeMap<String, Arc<CrdtCell>>,
    /// Atomic publication slot updated after every committed/rebuilt state or
    /// catalog registration change so snapshot captures read without contending
    /// on the engine mutex.
    pub(super) published: Arc<Mutex<Arc<CrdtPublished>>>,
    /// Snapshot registry for bumping per-collection structural epochs when
    /// history compaction, forget, or peer-id rotation rewrites history.
    pub(super) snapshots: OnceLock<Weak<SnapshotCore>>,
    /// Ordered applied rows for bounded enumeration.
    pub(super) live_ids: std::collections::BTreeMap<String, std::collections::BTreeSet<String>>,
    /// Retained ID capacities and conservative tree-node overhead.
    pub(super) live_id_bytes: usize,
    /// Per-collection share of `live_id_bytes` for O(1) lookup.
    pub(super) live_id_collection_bytes: HashMap<String, usize>,
    /// Monotonically increasing mutation ID. Used as delta ordering key.
    pub(super) next_mutation_id: AtomicU64,
    /// Unsent deltas accumulated since last sync ACK.
    /// Each entry: `(mutation_id, collection, doc_id, delta_bytes)`.
    pub(in crate::engine::crdt) pending_deltas: Vec<PendingDelta>,
    /// Cached sum of `delta_bytes.len()` across `pending_deltas` for O(1) memory reporting.
    pub(super) pending_delta_bytes: usize,
    /// Latest remote base image and valid interval per `(collection, document_id)`
    /// while one or more local deltas for that row remain pending at Origin.
    pub(in crate::engine::crdt) pending_remote_bases:
        HashMap<(String, String), super::remote_intent::RemoteBaseEntry>,
    /// Whether `Namespace::Crdt` `delta:` keys on disk have been reconciled against `pending_deltas`.
    pub(crate) delta_storage_reconciled: bool,
    /// Per-collection version: highest mutation_id that's been ACK'd by Origin.
    pub(super) acked_versions: HashMap<String, u64>,
    /// Conflict resolution policies per collection.
    /// Evaluated on sync when Origin rejects a delta.
    pub(in crate::engine::crdt) policies: nodedb_crdt::PolicyRegistry,
    /// Explicitly registered collection names for collections that exist in the
    /// catalog (e.g. bitemporal document collections) but have no Loro document
    /// yet (i.e. no row has been inserted).  Merged into
    /// `collection_names()` so that SQL SELECT works before the first insert.
    pub(super) registered_collections: std::collections::HashSet<String>,
    /// Oplog frontier each collection had when its snapshot was last written to
    /// storage.
    ///
    /// A snapshot export is O(document), not O(new operations), so exporting a
    /// collection whose frontier has not moved rewrites the identical bytes.
    /// Comparing against this map is what lets an idle store do no snapshot
    /// work at all.
    pub(in crate::engine::crdt) flushed_versions: HashMap<String, loro::VersionVector>,
    /// Size of each collection's base snapshot as last written.
    ///
    /// The denominator of the checkpoint decision: updates are folded back
    /// into the base once they reach a fraction of it.
    pub(in crate::engine::crdt) checkpoint_bytes: HashMap<String, usize>,
    /// Update bytes written on top of each collection's current base.
    pub(in crate::engine::crdt) delta_bytes: HashMap<String, usize>,
    /// Sequence the next update for each collection is stored under. Also the
    /// count of updates a checkpoint must delete.
    pub(in crate::engine::crdt) next_delta_seq: HashMap<String, u64>,
    /// Oplog frontier each collection's sync-authoring document had when its
    /// sync snapshot or delta was last written to storage.
    pub(in crate::engine::crdt) sync_flushed_versions: HashMap<String, loro::VersionVector>,
    /// Size of each collection's base sync snapshot as last written.
    pub(in crate::engine::crdt) sync_checkpoint_bytes: HashMap<String, usize>,
    /// Update bytes written on top of each collection's current sync base.
    pub(in crate::engine::crdt) sync_delta_bytes: HashMap<String, usize>,
    /// Sequence the next update for each collection's sync-authoring document
    /// is stored under.
    pub(in crate::engine::crdt) sync_next_delta_seq: HashMap<String, u64>,
    /// Persistence revisions for each collection's sync-authoring document.
    pub(super) sync_persistence_revisions: HashMap<String, u64>,
    /// How many times each collection's document has been structurally
    /// rewritten underneath its persisted form — that is, compacted.
    ///
    /// A flush plans and exports under the engine lock, then releases it while
    /// its batch commits. Compaction runs on its own timer and takes the same
    /// lock, so it can land in that window. It leaves the frontier where it was
    /// but discards the history behind it, which invalidates both the base on
    /// disk and any update exported from the old frontier — precisely what
    /// [`CrdtEngine::compact_history`] drops the marks for. Acknowledging the
    /// in-flight write by frontier alone would put those marks straight back,
    /// leaving the collection recorded as persisted in a form that no longer
    /// describes it. Each write carries the epoch it was planned at and is
    /// applied only while that still matches.
    pub(in crate::engine::crdt) state_epochs: HashMap<String, u64>,
    /// Pending deltas whose stored form is not known to match the queue, each
    /// with the revision of the entry that made it dirty.
    ///
    /// The queue is append-only and each entry is written under its own key,
    /// so an entry already on disk does not need rewriting. Only the ones
    /// added — or edited, when a send assigns a `seq` — since the last flush
    /// do. Without this the whole outbox is rewritten every tick, which for a
    /// replica with no Origin to acknowledge it means an unbounded queue
    /// rewritten in full once per `auto_flush_ms`.
    ///
    /// The revision is what makes the acknowledgement safe across the flush's
    /// own await: an entry queued — or re-dirtied by `set_pending_delta_seq` —
    /// while the batch was committing was never in that batch, and clearing the
    /// mark by membership alone would retire it unwritten. Nothing brings it
    /// back, because an append-only queue is only ever revisited when it
    /// changes, so the entry would stay in memory until the process ended and
    /// the write it carries would never reach Origin.
    pub(in crate::engine::crdt) unpersisted_deltas: HashMap<u64, u64>,
    /// Removed outbox entries awaiting durable deletion, each with its retirement revision.
    pub(super) retired_deltas: HashMap<u64, u64>,
    /// Exact maximum currently queued ID, independent of reserved private candidate IDs.
    pub(super) pending_max_mutation_id: u64,
    /// Revision stamped on the next queue addition, edit, or retirement.
    pub(in crate::engine::crdt) delta_revision: u64,
    /// Number of queue entries written and acknowledged durable.
    ///
    /// Exposed through [`CrdtEngine::pending_delta_write_count`] so callers can
    /// assert on write volume directly: an idle store must not advance it.
    pub(in crate::engine::crdt) delta_writes: u64,
    /// Number of full snapshot exports performed for persistence.
    ///
    /// Exposed through [`CrdtEngine::snapshot_export_count`] so callers can
    /// assert on export volume directly instead of inferring it from timings.
    pub(in crate::engine::crdt) snapshot_exports: AtomicU64,
    /// Secondary indexes maintained from every row write, once open wires
    /// them in. Each write updates them under the same engine borrow, so the
    /// entries a flush stages always match the rows it stages.
    pub(in crate::engine::crdt) indexes: Option<std::sync::Arc<crate::index::IndexCatalog>>,
    /// Local-only mode: sync is disabled for this store.
    ///
    /// No write queues a delta. Documents persist as one row per document,
    /// and the in-memory documents are rebuilt without history.
    pub(in crate::engine::crdt) local_only: bool,
    /// Rows changed since their stored form, per collection, each with the
    /// revision of the change that made it dirty. Local-only mode only.
    pub(in crate::engine::crdt) local_dirty:
        HashMap<String, std::collections::BTreeMap<String, u64>>,
    /// Revision stamped on the next dirty-row mark.
    pub(in crate::engine::crdt) local_revision: u64,
    /// Collections whose stored marker is durable. Local-only mode only.
    pub(in crate::engine::crdt) local_marked: std::collections::HashSet<String>,
    /// Local operation count of each collection right after its last rebuild.
    pub(in crate::engine::crdt) local_rebuilt_ops: HashMap<String, i32>,
    /// Shared session auth context for fail-closed RLS admission on remote imports.
    pub(in crate::engine::crdt) auth_context: crate::auth::AuthContextSlot,
    /// Shared RLS policy registry for fail-closed write admission on remote imports.
    pub(in crate::engine::crdt) rls_policies: crate::auth::RlsPolicyRegistry,
}

/// A pending (unsent) delta waiting to be synced to Origin.
#[derive(
    Debug,
    Clone,
    serde::Serialize,
    serde::Deserialize,
    zerompk::ToMessagePack,
    zerompk::FromMessagePack,
)]
pub struct PendingDelta {
    /// Monotonic mutation ID (for ordering and dedup).
    pub mutation_id: u64,
    /// Collection this delta applies to.
    pub collection: String,
    /// Document/row ID affected.
    pub document_id: String,
    /// Loro delta bytes (compact binary).
    pub delta_bytes: Vec<u8>,
    /// Stable idempotent-producer seq for this delta. 0 = unassigned;
    /// assigned at first send and reused on reconnect re-send so Origin
    /// dedups instead of double-applying.
    #[serde(default)]
    pub seq: u64,
    /// First valid instant the write named for the row, in ms since the
    /// Unix epoch. `None` with `valid_until_ms: None` names no interval.
    /// The delta push carries both bounds in its envelope.
    pub valid_from_ms: Option<i64>,
    /// End of validity the write named, exclusive. `None` with a
    /// `valid_from_ms` is open-ended.
    pub valid_until_ms: Option<i64>,
    /// The write changed the row's valid interval only. Loro skips a value
    /// that is already set, so such a write stages no operation.
    /// `delta_bytes` is then empty and the bounds name the new interval.
    /// Origin writes a new version of the row with its current body.
    pub interval_only: bool,
    /// System ordinal of the history version the write recorded. `None`
    /// when the write recorded no history version. A rollback of this delta
    /// restores the interval of the row's version just before it.
    pub history_ordinal: Option<i64>,
    /// Field-level local intent of this write so incoming remote pushes can
    /// preserve unsent local edits without emitting echo deltas.
    #[serde(default)]
    pub local_intent: Option<super::remote_intent::PendingRowIntent>,
}
