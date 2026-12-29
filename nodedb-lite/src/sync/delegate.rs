//! `SyncDelegate` — the callback interface the transport uses to read pending
//! work from the owning `NodeDbLite` and to apply inbound state changes.
//!
//! Held as `Arc<dyn SyncDelegate>` by the transport so the runner does not
//! own the database.
//!
//! The trait compiles without the `sync` feature. `NodeDbLite` implements it
//! in every native build, so inbound-apply logic stays testable and usable
//! by an embedder-provided transport. Only the WebSocket transport that
//! drives it is feature-gated.

use super::delegate_array_catch_up::SyncArrayCatchUpDelegate;
use super::delegate_catch_up::SyncCatchUpDelegate;
use crate::engine::crdt::engine::PendingDelta;
use crate::error::LiteError;
#[cfg(feature = "array")]
use crate::sync::array::PendingArrayOp;
use crate::sync::outbound::columnar::PendingColumnarEntry;
use crate::sync::outbound::fts::PendingFtsOperation;
use crate::sync::outbound::kv::PendingKvWrite;
use crate::sync::outbound::spatial::{PendingSpatialDelete, PendingSpatialInsert};
use crate::sync::outbound::timeseries::PendingTimeseriesBatch;
use crate::sync::outbound::vector::PendingVectorOperation;

/// Callback interface for the sync runner to read/write pending deltas
/// from the owning `NodeDbLite`. This avoids the runner owning the database.
///
/// **Runtime contract:** All methods are called from inside a Tokio runtime
/// (via `run_sync_loop`). Implementations MUST NOT use
/// `tokio::task::block_in_place` to call `&self` async methods — that
/// pattern panics on `current_thread` runtimes and is exactly what this
/// trait was redesigned to avoid. Async work (e.g. persisting a synced
/// function definition to storage) belongs on `import_definition`, which
/// is `async fn` for that reason. Sync methods that touch only in-memory
/// state may stay sync.
#[async_trait::async_trait]
///
/// The purge catch-up, the sync watermark and the persisted shape set live
/// on the supertrait [`SyncCatchUpDelegate`]. The end of each array
/// catch-up lives on [`SyncArrayCatchUpDelegate`].
pub trait SyncDelegate:
    SyncCatchUpDelegate + SyncArrayCatchUpDelegate + Send + Sync + 'static
{
    /// This instance's durable identity: `lite_id`, `epoch`, and the Loro peer
    /// id local operations are authored under.
    ///
    /// Read for every frame rather than cached by the transport. All three
    /// change while a session is alive — a `peer_id_collision` refusal rotates
    /// the peer id, a reported fork replaces the whole identity — and a frame
    /// stamped from a stale copy carries exactly the identity Origin refused.
    fn sync_identity(&self) -> crate::identity::LiteIdentity;

    /// Replace this instance's producer identity after Origin reports a fork,
    /// re-authoring local state under it.
    ///
    /// Async because it persists the new identity and flushes the rebuilt
    /// documents; a rotation that is not durable resumes the forked identity
    /// on the next open.
    async fn regenerate_identity(&self);

    /// Adopt a new Loro peer id after Origin refuses the current one as
    /// another replica's, re-authoring local state under it.
    async fn rotate_peer_id(&self);

    /// Get all pending CRDT deltas to push to Origin.
    fn pending_deltas(&self) -> Vec<PendingDelta>;
    /// Assign a stable stream seq to a pending CRDT delta (first-send only).
    ///
    /// No-op if the delta already has a non-zero seq, so the same seq is
    /// reused on reconnect re-sends and Origin can deduplicate.
    async fn set_pending_delta_seq(&self, mutation_id: u64, seq: u64);
    /// Acknowledge deltas up to the given mutation_id.
    fn acknowledge(&self, mutation_id: u64);
    /// Reject a specific delta (rollback optimistic state).
    async fn reject(&self, mutation_id: u64);
    /// Reject a delta with policy-aware resolution.
    /// Consults the PolicyRegistry before deciding how to handle the rejection.
    async fn reject_with_policy(
        &self,
        mutation_id: u64,
        hint: &nodedb_types::sync::compensation::CompensationHint,
    );
    /// Import remote deltas from Origin into `collection`'s local CRDT state.
    ///
    /// The collection travels with the update because each collection has its
    /// own Loro document; the update bytes alone do not identify the target.
    /// `row_intervals` names the stored valid interval of each row the
    /// update writes live. Each row's history version takes it.
    ///
    /// An error leaves the collection without the update. The transport
    /// then holds the delta unacknowledged and asks Origin to resync the
    /// collection.
    async fn import_remote(
        &self,
        collection: &str,
        data: &[u8],
        row_intervals: &[nodedb_types::sync::wire::RowValidInterval],
    ) -> Result<(), nodedb_types::error::NodeDbError>;

    /// Replace one document shape's rows on `collection` with a complete
    /// Origin snapshot.
    ///
    /// Every row of `rows` lands as Origin's post-image, as a row push does.
    /// A local row the snapshot lacks is removed when `scope` says it leaves,
    /// and no local write of it waits to reach Origin. See
    /// [`crate::sync::shape_snapshot`] for the rule.
    async fn apply_shape_snapshot(
        &self,
        collection: &str,
        rows: Vec<crate::sync::shape_snapshot::SnapshotRow>,
        scope: &crate::sync::shape_snapshot::ShapeRowScope,
    ) -> Result<crate::sync::shape_snapshot::ShapeSnapshotApplied, nodedb_types::error::NodeDbError>;

    /// Apply a server-originated row post-image (opcode `0x15`).
    ///
    /// Distinct from [`Self::import_remote`], which takes Loro update bytes.
    /// Origin sends this for writes with no client-authored CRDT operation to
    /// replicate — SQL DML, and DDL-managed system rows such as retention
    /// policies and alerts — carrying the row's full post-image (or, for a
    /// delete, an empty payload and [`RowOp::Delete`]). An upsert names the
    /// stored valid interval of the Origin version it reflects, and the
    /// row's history version takes it.
    ///
    /// A KV collection's post-image is the `{key, value…}` row every KV read
    /// returns. A payload that is not a row map is a serialization error,
    /// and nothing is applied.
    ///
    /// Async because applying the row writes through to local storage.
    ///
    /// [`RowOp::Delete`]: nodedb_types::sync::wire::RowOp::Delete
    async fn apply_remote_row(
        &self,
        msg: &nodedb_types::sync::wire::RowPushMsg,
    ) -> Result<(), nodedb_types::error::NodeDbError>;
    /// Import a definition sync message (function/trigger/procedure) from Origin.
    /// Async because persisting the definition to storage involves
    /// KV store writes through `spawn_blocking`.
    async fn import_definition(&self, msg: &nodedb_types::sync::wire::DefinitionSyncMsg);

    /// Materialize a collection announced by a sync peer (opcode `0x13`).
    ///
    /// Create-if-absent registers the collection from the descriptor and
    /// persists authoritative metadata so the SQL catalog surfaces the real
    /// engine, bitemporal flag, and columns. Async because it performs storage
    /// reads/writes. Errors are logged and swallowed at the impl boundary so a
    /// bad announcement never kills the sync session.
    async fn import_collection_schema(
        &self,
        msg: &nodedb_types::sync::wire::CollectionSchemaSyncMsg,
    );

    /// Apply a single `ArrayDelta` frame from Origin.
    ///
    /// An applied or already-present op advances the array's catch-up
    /// high-water mark to its HLC. Returns the `ArrayAckMsg` to send back to
    /// Origin (advancing its GC frontier), or `None` if the frame was already
    /// applied (idempotent) or rejected (logged as a warning).
    ///
    /// Async because recording the high-water mark writes to storage.
    #[cfg(feature = "array")]
    async fn handle_array_delta(
        &self,
        msg: &nodedb_types::sync::wire::ArrayDeltaMsg,
    ) -> Option<nodedb_types::sync::wire::ArrayAckMsg>;

    /// Apply a batch of `ArrayDelta` frames from Origin.
    ///
    /// Applies each op in order. The catch-up high-water mark advances to
    /// the last op before the first rejected op, so a rejected op is asked
    /// for again on the next catch-up. Returns the `ArrayAckMsg` for the
    /// highest HLC applied (or `None` if the batch was empty or all ops were
    /// idempotent/rejected).
    #[cfg(feature = "array")]
    async fn handle_array_delta_batch(
        &self,
        msg: &nodedb_types::sync::wire::ArrayDeltaBatchMsg,
    ) -> Option<nodedb_types::sync::wire::ArrayAckMsg>;

    /// Process an `ArrayReject` from Origin.
    ///
    /// Applies the reason's [`RejectDisposition`]: a `Drop` removes the op
    /// from the pending queue, and every other disposition keeps it. For
    /// `RetentionFloor`, persists the array's catch-up flag and returns the
    /// catch-up request to send: it starts at `Hlc::ZERO`, so Origin answers
    /// with a snapshot. Returns `None` for every other reason.
    ///
    /// [`RejectDisposition`]: crate::sync::array::RejectDisposition
    #[cfg(feature = "array")]
    async fn handle_array_reject(
        &self,
        msg: &nodedb_types::sync::wire::ArrayRejectMsg,
    ) -> Option<nodedb_types::sync::wire::ArrayCatchupRequestMsg>;

    /// Buffer an `ArraySnapshot` header from Origin. Errors are logged.
    #[cfg(feature = "array")]
    async fn handle_array_snapshot(&self, msg: &nodedb_types::sync::wire::ArraySnapshotMsg);

    /// Buffer an `ArraySnapshotChunk` from Origin.
    ///
    /// On the last chunk the snapshot is assembled and applied: the array's
    /// catch-up flag is cleared, its high-water mark advances to the
    /// snapshot HLC, and the `ArrayAckMsg` carrying that HLC is returned.
    /// Returns `None` while chunks remain. An assembly or apply error is
    /// logged and flags the array, so the next session asks for a snapshot
    /// again.
    #[cfg(feature = "array")]
    async fn handle_array_snapshot_chunk(
        &self,
        msg: &nodedb_types::sync::wire::ArraySnapshotChunkMsg,
    ) -> Option<nodedb_types::sync::wire::ArrayAckMsg>;

    /// Start the array catch-up round for a newly connected session.
    ///
    /// Returns one `ArrayCatchupRequestMsg` per array this replica holds,
    /// each starting at the array's catch-up high-water mark (or `Hlc::ZERO`
    /// when flagged for a snapshot). Drops partial snapshot assemblies from
    /// the previous session. Returns an empty list when no arrays exist.
    #[cfg(feature = "array")]
    fn begin_array_catchup(&self) -> Vec<nodedb_types::sync::wire::ArrayCatchupRequestMsg>;

    /// Apply an array frame from Origin whose body did not decode. It names
    /// no array, so every array's catch-up high-water mark holds. Returns
    /// one catch-up request per array from its held mark, so this session
    /// asks Origin for the skipped op too. Each catch-up's end marker
    /// releases its array.
    #[cfg(feature = "array")]
    fn hold_array_catchup(&self) -> Vec<nodedb_types::sync::wire::ArrayCatchupRequestMsg>;

    // ── Array push ───────────────────────────────────────────────────────────
    /// Up to `limit` queued local array ops with an HLC strictly greater than
    /// `after`, in HLC order. `None` starts at the head of the queue.
    #[cfg(feature = "array")]
    async fn pending_array_ops(
        &self,
        after: Option<nodedb_array::sync::hlc::Hlc>,
        limit: usize,
    ) -> Result<Vec<PendingArrayOp>, crate::error::LiteError>;

    /// Persist `op.seq` into the queued op before its first send.
    ///
    /// On an error the caller does not send, and the op waits for a later
    /// tick.
    #[cfg(feature = "array")]
    async fn persist_array_op_seq(&self, op: &PendingArrayOp) -> Result<(), LiteError>;

    /// Remove the queued array ops named in `hlcs`: ops Origin applied, and
    /// ops the push loop cannot encode. Ops no longer queued are skipped.
    #[cfg(feature = "array")]
    async fn retire_array_ops(
        &self,
        hlcs: &[nodedb_array::sync::hlc::Hlc],
    ) -> Result<(), crate::error::LiteError>;

    /// The `ArraySchema` body announcing `array`'s current schema to Origin:
    /// the schema HLC and Loro snapshot, read together. Returns `None` when
    /// `array` has no local schema.
    #[cfg(feature = "array")]
    fn array_schema_announce(
        &self,
        array: &str,
    ) -> Result<Option<nodedb_types::sync::wire::ArraySchemaSyncMsg>, crate::error::LiteError>;

    // ── Columnar ─────────────────────────────────────────────────────────────
    /// Read a bounded durable prefix of inserts and deletes, excluding
    /// in-flight entries.
    async fn pending_columnar_batches(
        &self,
    ) -> Result<Vec<(Vec<u8>, PendingColumnarEntry)>, crate::error::LiteError>;
    /// Atomically stamp pending bytes. False means the entry already retired.
    async fn stamp_columnar_batch(
        &self,
        key: &[u8],
        batch: &mut PendingColumnarEntry,
    ) -> Result<bool, crate::error::LiteError>;
    /// Register exact durable bytes before sending.
    async fn mark_columnar_batch_in_flight(
        &self,
        batch: &PendingColumnarEntry,
    ) -> Result<(), crate::error::LiteError>;
    /// Retire exact identity. A consumed ACK atomically records its frontier.
    async fn acknowledge_columnar_batch(
        &self,
        batch_id: u64,
        collection: &str,
        applied_seq: u64,
    ) -> Result<(), crate::error::LiteError>;

    // ── Vector ───────────────────────────────────────────────────────────────
    /// Read one bounded operation prefix across vector inserts and deletes.
    async fn pending_vector_operations(&self) -> Result<Vec<PendingVectorOperation>, LiteError>;

    /// Atomically stamp the durable operation. False means an ACK already retired it.
    async fn stamp_vector_operation(
        &self,
        operation: &mut PendingVectorOperation,
    ) -> Result<bool, crate::error::LiteError>;

    /// Register the stamped operation before sending its frame.
    async fn mark_vector_operation_in_flight(
        &self,
        operation: &PendingVectorOperation,
    ) -> Result<(), crate::error::LiteError>;

    /// Commit the terminal ACK and exact pending deletion before removing in-flight state.
    async fn acknowledge_vector_operation(
        &self,
        namespace: nodedb_types::Namespace,
        batch_id: u64,
        collection: &str,
        applied_seq: u64,
    ) -> Result<(), crate::error::LiteError>;

    // ── FTS ──────────────────────────────────────────────────────────────────
    /// Read one bounded operation prefix across fts inserts and deletes.
    async fn pending_fts_operations(&self) -> Result<Vec<PendingFtsOperation>, LiteError>;

    /// Atomically stamp the durable operation. False means an ACK already retired it.
    async fn stamp_fts_operation(
        &self,
        operation: &mut PendingFtsOperation,
    ) -> Result<bool, crate::error::LiteError>;

    /// Register the stamped operation before sending its frame.
    async fn mark_fts_operation_in_flight(
        &self,
        operation: &PendingFtsOperation,
    ) -> Result<(), crate::error::LiteError>;

    /// Commit the terminal ACK and exact pending deletion before removing in-flight state.
    async fn acknowledge_fts_operation(
        &self,
        namespace: nodedb_types::Namespace,
        batch_id: u64,
        collection: &str,
        applied_seq: u64,
    ) -> Result<(), crate::error::LiteError>;

    // ── Spatial ──────────────────────────────────────────────────────────────
    /// Drain up to `PUSH_DRAIN_LIMIT` pending insert entries, skipping in-flight.
    async fn pending_spatial_inserts(&self) -> Vec<(Vec<u8>, PendingSpatialInsert)>;
    /// Record that a spatial insert has been sent and is awaiting Origin ack.
    async fn mark_spatial_insert_in_flight(&self, batch_id: u64, durable_key: Vec<u8>);
    /// Inspect the in-flight spatial insert entry for `batch_id`, if any.
    async fn in_flight_spatial_insert(
        &self,
        batch_id: u64,
    ) -> Result<Option<PendingSpatialInsert>, LiteError>;
    /// On Origin ack: delete the durable entry and remove the in-flight record.
    async fn ack_spatial_insert_in_flight(&self, batch_id: u64) -> Result<(), LiteError>;
    /// Delete the durable insert entry directly (for un-encodable entries).
    async fn acknowledge_spatial_insert(&self, durable_key: Vec<u8>);

    /// Drain up to `PUSH_DRAIN_LIMIT` pending spatial delete entries, skipping in-flight.
    async fn pending_spatial_deletes(&self) -> Vec<(Vec<u8>, PendingSpatialDelete)>;
    /// Record that a spatial delete has been sent and is awaiting Origin ack.
    async fn mark_spatial_delete_in_flight(&self, batch_id: u64, durable_key: Vec<u8>);
    /// Inspect the in-flight spatial delete entry for `batch_id`, if any.
    async fn in_flight_spatial_delete(
        &self,
        batch_id: u64,
    ) -> Result<Option<PendingSpatialDelete>, LiteError>;
    /// On Origin ack: delete the durable entry and remove the in-flight record.
    async fn ack_spatial_delete_in_flight(&self, batch_id: u64) -> Result<(), LiteError>;
    /// Delete the durable delete entry directly (for un-encodable entries).
    async fn acknowledge_spatial_delete(&self, durable_key: Vec<u8>);

    // ── Timeseries ───────────────────────────────────────────────────────────
    /// Read a bounded durable prefix, excluding in-flight entries.
    async fn pending_timeseries_batches(
        &self,
    ) -> Result<Vec<(Vec<u8>, PendingTimeseriesBatch)>, crate::error::LiteError>;
    /// Atomically stamp pending bytes. False means the entry already retired.
    async fn stamp_timeseries_batch(
        &self,
        key: &[u8],
        batch: &mut PendingTimeseriesBatch,
    ) -> Result<bool, crate::error::LiteError>;
    /// Register exact durable bytes before sending.
    async fn mark_timeseries_batch_in_flight(
        &self,
        batch: &PendingTimeseriesBatch,
    ) -> Result<(), crate::error::LiteError>;
    /// Retire exact identity. Consumed ACKs also retire this collection's applied prefix.
    async fn acknowledge_timeseries_batch(
        &self,
        batch_id: u64,
        collection: &str,
        applied_seq: u64,
    ) -> Result<(), crate::error::LiteError>;

    // ── KV ───────────────────────────────────────────────────────────────────
    /// Read a bounded durable prefix, excluding in-flight entries.
    async fn pending_kv_writes(&self) -> Result<Vec<(Vec<u8>, PendingKvWrite)>, LiteError>;
    /// Atomically stamp pending bytes. False means the entry already retired.
    async fn stamp_kv_write(
        &self,
        key: &[u8],
        write: &mut PendingKvWrite,
    ) -> Result<bool, LiteError>;
    /// Register exact durable bytes before sending.
    async fn mark_kv_write_in_flight(&self, write: &PendingKvWrite) -> Result<(), LiteError>;
    /// Retire exact identity. A consumed ACK atomically records its frontier.
    async fn retire_kv_write(
        &self,
        batch_id: u64,
        collection: &str,
        applied_seq: u64,
    ) -> Result<(), crate::error::LiteError>;

    /// Persist an assigned stream seq into the durable spatial insert entry at `key`.
    async fn persist_spatial_insert_seq(
        &self,
        key: &[u8],
        insert: &PendingSpatialInsert,
    ) -> Result<(), crate::error::LiteError>;

    /// Persist an assigned stream seq into the durable spatial delete entry at `key`.
    async fn persist_spatial_delete_seq(
        &self,
        key: &[u8],
        delete: &PendingSpatialDelete,
    ) -> Result<(), crate::error::LiteError>;

    // ── Reconnect ────────────────────────────────────────────────────────────

    /// Clear all engine in-flight maps on reconnect.
    ///
    /// The durable entries are still in storage and will be re-drained on the
    /// next push tick. Origin's idempotent gate deduplicates re-sent batches.
    async fn clear_engine_in_flight(&self);

    // ── Producer state ───────────────────────────────────────────────────────

    /// Durably persist the server-assigned `producer_id` and `accepted_epoch`
    /// so they survive process restart and can be reloaded on reconnect.
    ///
    /// Called after every successful handshake acknowledgement.
    async fn persist_producer_state(&self, producer_id: u64, accepted_epoch: u64);

    /// Load the last-persisted `producer_id` and `accepted_epoch`.
    ///
    /// Returns `(0, 0)` if no state has been persisted yet (first run).
    /// Called at the start of each connection attempt so the client has its
    /// identity available before the outbound handshake is built.
    async fn load_producer_state(&self) -> (u64, u64);

    // ── Stream sequence ──────────────────────────────────────────────────────

    /// Persist the next monotonic sequence before returning it.
    async fn next_stream_seq(&self, stream_id: u64) -> Result<u64, crate::error::LiteError>;

    /// Record that Origin has applied `applied_seq` for `stream_id`.
    ///
    /// Delegates to `StreamSeqTracker::record_ack`. Errors are logged and
    /// ignored — the last_assigned frontier already prevents re-sending
    /// un-acked seqs, so this is a refinement of the acknowledged frontier.
    async fn record_stream_ack(&self, stream_id: u64, applied_seq: u64);

    // ── Collection schema (outbound announce) ───────────────────────────────

    /// Look up a collection's persisted metadata by name, for building the
    /// outbound `CollectionSchema` (opcode `0x13`) announce sent before a
    /// collection's first CRDT delta in a sync session.
    ///
    /// Returns `None` when the collection has neither persisted metadata nor
    /// a local CRDT document. The caller skips the announce. Its CRDT deltas
    /// then wait: Origin refuses a delta that states no incarnation.
    async fn get_collection_meta(
        &self,
        name: &str,
    ) -> Option<crate::nodedb::collection::CollectionMeta>;
    /// Current `descriptor_version` per collection for schema re-announce detection.
    fn collection_schema_versions(&self) -> std::collections::HashMap<String, u64> {
        std::collections::HashMap::new()
    }

    // ── Collection incarnation ──────────────────────────────────────────────

    /// Every collection incarnation Origin reported, as last persisted, by
    /// collection name. Read on each connect. Empty on a first run.
    async fn load_collection_incarnations(
        &self,
    ) -> std::collections::HashMap<String, nodedb_types::hlc::Hlc>;

    /// Collections whose stale incarnation requires another schema announcement after restart.
    async fn pending_collection_reannouncements(&self) -> Vec<String> {
        Vec::new()
    }

    /// Persist the incarnation Origin reported for `collection`. `None`
    /// removes the held value and persists another schema announcement.
    async fn persist_collection_incarnation(
        &self,
        collection: &str,
        incarnation: Option<nodedb_types::hlc::Hlc>,
    ) -> Result<(), nodedb_types::error::NodeDbError>;

    /// Drop `collection`'s local CRDT state and its pending CRDT deltas,
    /// durably, and without queueing a delta.
    ///
    /// Origin asks for this when it dropped the collection and created it
    /// again: the local rows and the queued deltas belong to the replaced
    /// incarnation. Returns the number of pending deltas dropped.
    async fn drop_collection_sync_state(
        &self,
        collection: &str,
    ) -> Result<usize, nodedb_types::error::NodeDbError>;
}
