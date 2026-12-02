//! Recording `SyncDelegate` used by the transport integration tests.
//!
//! Every callback the transport can invoke is implemented; the handful the
//! dispatch/push tests assert on record into a `std::sync::Mutex` (not
//! tokio's) so assertions can read them from outside an async context.

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use nodedb_lite::LiteError;
use nodedb_lite::engine::crdt::engine::PendingDelta;
use nodedb_lite::nodedb::CollectionMeta;
use nodedb_lite::sync::array::PendingArrayOp;
use nodedb_lite::sync::outbound::columnar::PendingColumnarEntry;
use nodedb_lite::sync::{
    PendingKvWrite, PendingSpatialDelete, PendingSpatialInsert, PendingTimeseriesBatch,
    SyncArrayCatchUpDelegate, SyncCatchUpDelegate, SyncDelegate,
};

pub struct MockDelegate {
    acked_up_to: AtomicU64,
    rejected: std::sync::Mutex<Vec<u64>>,
    imported: std::sync::Mutex<Vec<(String, Vec<u8>)>>,
    snapshots: std::sync::Mutex<Vec<(String, Vec<String>)>>,
    snapshot_scopes: std::sync::Mutex<Vec<nodedb_lite::sync::shape_snapshot::ShapeRowScope>>,
    applied_rows: std::sync::Mutex<Vec<(String, String, nodedb_types::sync::wire::RowOp)>>,
    imported_schemas: std::sync::Mutex<Vec<String>>,
    pending: std::sync::Mutex<Vec<PendingDelta>>,
    collection_metas: std::sync::Mutex<std::collections::HashMap<String, CollectionMeta>>,
    identity: std::sync::Mutex<nodedb_lite::identity::LiteIdentity>,
    identity_changes: AtomicU64,
    peer_id_rotations: AtomicU64,
    refuse_rows: AtomicBool,
    refuse_imports: AtomicBool,
    kv_pending: std::sync::Mutex<Vec<(Vec<u8>, PendingKvWrite)>>,
    kv_in_flight: std::sync::Mutex<Vec<u64>>,
    kv_retired: std::sync::Mutex<Vec<u64>>,
    stream_acks: std::sync::Mutex<Vec<(u64, u64)>>,
    in_flight_clears: AtomicU64,
    /// The stored collection incarnations. They outlive a client, as storage
    /// outlives a restart.
    incarnations: std::sync::Mutex<std::collections::HashMap<String, nodedb_types::hlc::Hlc>>,
    /// Collections passed to `drop_collection_sync_state`, in order.
    dropped_collections: std::sync::Mutex<Vec<String>>,
    reannouncements: std::sync::Mutex<std::collections::HashSet<String>>,
    /// Collections passed to `purge_collection`, in order.
    purged: std::sync::Mutex<Vec<String>>,
    /// Collections passed to `drop_collection_local_state`, in order.
    local_state_drops: std::sync::Mutex<Vec<String>>,
    /// The persisted sync watermark.
    server_watermark: AtomicU64,
    /// The persisted shape set.
    persisted_shapes: std::sync::Mutex<Vec<nodedb_types::sync::shape::ShapeDefinition>>,
    /// Array catch-up, snapshot, and push-queue state.
    pub array: super::mock_array::MockArrayState,
    pub vector: super::mock_vector::MockVectorState,
    pub fts: super::mock_fts::MockFtsState,
}

impl Default for MockDelegate {
    fn default() -> Self {
        Self::new()
    }
}

impl MockDelegate {
    pub fn new() -> Self {
        Self {
            acked_up_to: AtomicU64::new(0),
            rejected: std::sync::Mutex::new(Vec::new()),
            imported: std::sync::Mutex::new(Vec::new()),
            snapshots: std::sync::Mutex::new(Vec::new()),
            snapshot_scopes: std::sync::Mutex::new(Vec::new()),
            applied_rows: std::sync::Mutex::new(Vec::new()),
            imported_schemas: std::sync::Mutex::new(Vec::new()),
            pending: std::sync::Mutex::new(Vec::new()),
            collection_metas: std::sync::Mutex::new(std::collections::HashMap::new()),
            identity: std::sync::Mutex::new(nodedb_lite::identity::LiteIdentity {
                lite_id: "mock-lite".to_string(),
                epoch: 1,
                peer_id: nodedb_lite::identity::mint_peer_id(),
            }),
            identity_changes: AtomicU64::new(0),
            peer_id_rotations: AtomicU64::new(0),
            refuse_rows: AtomicBool::new(false),
            refuse_imports: AtomicBool::new(false),
            kv_pending: std::sync::Mutex::new(Vec::new()),
            kv_in_flight: std::sync::Mutex::new(Vec::new()),
            kv_retired: std::sync::Mutex::new(Vec::new()),
            stream_acks: std::sync::Mutex::new(Vec::new()),
            in_flight_clears: AtomicU64::new(0),
            incarnations: std::sync::Mutex::new(std::collections::HashMap::new()),
            dropped_collections: std::sync::Mutex::new(Vec::new()),
            reannouncements: std::sync::Mutex::new(std::collections::HashSet::new()),
            purged: std::sync::Mutex::new(Vec::new()),
            local_state_drops: std::sync::Mutex::new(Vec::new()),
            server_watermark: AtomicU64::new(0),
            persisted_shapes: std::sync::Mutex::new(Vec::new()),
            array: super::mock_array::MockArrayState::default(),
            vector: super::mock_vector::MockVectorState::default(),
            fts: super::mock_fts::MockFtsState::default(),
        }
    }

    /// Collections purged, in order.
    pub fn purged(&self) -> Vec<String> {
        self.purged.lock().expect("purged lock").clone()
    }

    /// Collections whose local state a database resync dropped, in order.
    pub fn local_state_drops(&self) -> Vec<String> {
        self.local_state_drops
            .lock()
            .expect("local_state_drops lock")
            .clone()
    }

    /// The persisted sync watermark.
    pub fn server_watermark(&self) -> u64 {
        self.server_watermark.load(Ordering::SeqCst)
    }

    /// The persisted shape set.
    pub fn persisted_shapes(&self) -> Vec<nodedb_types::sync::shape::ShapeDefinition> {
        self.persisted_shapes
            .lock()
            .expect("persisted_shapes lock")
            .clone()
    }

    /// Store `shapes` as if a prior session persisted them.
    pub fn set_persisted_shapes(&self, shapes: Vec<nodedb_types::sync::shape::ShapeDefinition>) {
        *self.persisted_shapes.lock().expect("persisted_shapes lock") = shapes;
    }

    /// Store `watermark` as if a prior session persisted it.
    pub fn set_server_watermark(&self, watermark: u64) {
        self.server_watermark.store(watermark, Ordering::SeqCst);
    }

    /// The stored incarnation of `collection`, if any.
    pub fn stored_incarnation(&self, collection: &str) -> Option<nodedb_types::hlc::Hlc> {
        self.incarnations
            .lock()
            .expect("incarnations lock")
            .get(collection)
            .copied()
    }

    /// Collections whose local sync state was dropped, in order.
    pub fn dropped_collections(&self) -> Vec<String> {
        self.dropped_collections
            .lock()
            .expect("dropped_collections lock")
            .clone()
    }

    /// Make `apply_remote_row` refuse every row with a serialization error.
    pub fn refuse_rows(&self) {
        self.refuse_rows.store(true, Ordering::Relaxed);
    }

    /// Make `import_remote` refuse every delta with a storage error.
    pub fn refuse_imports(&self) {
        self.refuse_imports.store(true, Ordering::Relaxed);
    }

    /// Queue KV writes for the push loop, as `(durable_key, write)` pairs.
    pub fn set_pending_kv(&self, mut writes: Vec<(Vec<u8>, PendingKvWrite)>) {
        for (key, write) in &mut writes {
            write.batch_id = u64::from_be_bytes(key.as_slice().try_into().expect("8-byte key"));
        }
        *self.kv_pending.lock().expect("kv_pending lock") = writes;
    }

    /// Batch ids passed to `retire_kv_write`, in order.
    pub fn retired_kv(&self) -> Vec<u64> {
        self.kv_retired.lock().expect("kv_retired lock").clone()
    }

    /// `(stream_id, applied_seq)` pairs passed to `record_stream_ack`.
    pub fn stream_acks(&self) -> Vec<(u64, u64)> {
        self.stream_acks.lock().expect("stream_acks lock").clone()
    }

    /// How many times `clear_engine_in_flight` was invoked.
    pub fn in_flight_clears(&self) -> u64 {
        self.in_flight_clears.load(Ordering::Relaxed)
    }

    /// The Loro peer id this delegate currently reports.
    pub fn peer_id(&self) -> u64 {
        self.identity.lock().expect("identity lock").peer_id
    }

    /// How many times `rotate_peer_id` was invoked.
    pub fn peer_id_rotations(&self) -> u64 {
        self.peer_id_rotations.load(Ordering::Relaxed)
    }

    /// How many times `regenerate_identity` was invoked.
    pub fn identity_changes(&self) -> u64 {
        self.identity_changes.load(Ordering::Relaxed)
    }

    /// Highest mutation id passed to `acknowledge`, or 0 if none.
    pub fn acked_up_to(&self) -> u64 {
        self.acked_up_to.load(Ordering::Relaxed)
    }

    /// Mutation ids passed to `reject` / `reject_with_policy`, in order.
    pub fn rejected(&self) -> Vec<u64> {
        self.rejected.lock().expect("rejected lock").clone()
    }

    /// `(collection, bytes)` pairs passed to `import_remote`, in order.
    pub fn imported(&self) -> Vec<(String, Vec<u8>)> {
        self.imported.lock().expect("imported lock").clone()
    }

    /// `(collection, row ids)` of each shape snapshot applied, in order.
    pub fn snapshots(&self) -> Vec<(String, Vec<String>)> {
        self.snapshots.lock().expect("snapshots lock").clone()
    }

    /// The row scope of each snapshot applied so far, in application order.
    pub fn snapshot_scopes(&self) -> Vec<nodedb_lite::sync::shape_snapshot::ShapeRowScope> {
        self.snapshot_scopes
            .lock()
            .expect("snapshot scopes lock")
            .clone()
    }

    /// Snapshot of rows applied so far, in application order.
    pub fn applied_rows(&self) -> Vec<(String, String, nodedb_types::sync::wire::RowOp)> {
        self.applied_rows.lock().expect("applied_rows lock").clone()
    }

    /// Names of the collection schemas imported, in order.
    pub fn imported_schemas(&self) -> Vec<String> {
        self.imported_schemas
            .lock()
            .expect("imported_schemas lock")
            .clone()
    }

    pub fn set_pending(&self, deltas: Vec<PendingDelta>) {
        *self.pending.lock().expect("pending lock") = deltas;
    }

    pub fn set_collection_meta(&self, name: &str, meta: CollectionMeta) {
        self.collection_metas
            .lock()
            .expect("collection_metas lock")
            .insert(name.to_string(), meta);
    }
}

#[async_trait::async_trait]
impl SyncDelegate for MockDelegate {
    fn sync_identity(&self) -> nodedb_lite::identity::LiteIdentity {
        self.identity.lock().expect("identity lock").clone()
    }
    async fn regenerate_identity(&self) {
        let mut identity = self.identity.lock().expect("identity lock");
        identity.lite_id = format!("{}-regenerated", identity.lite_id);
        identity.epoch = 1;
        identity.peer_id = nodedb_lite::identity::mint_peer_id();
        self.identity_changes.fetch_add(1, Ordering::Relaxed);
    }
    async fn rotate_peer_id(&self) {
        let mut identity = self.identity.lock().expect("identity lock");
        identity.peer_id = nodedb_lite::identity::mint_peer_id();
        self.peer_id_rotations.fetch_add(1, Ordering::Relaxed);
    }
    fn pending_deltas(&self) -> Vec<PendingDelta> {
        self.pending.lock().expect("pending lock").clone()
    }
    fn acknowledge(&self, mutation_id: u64) {
        self.acked_up_to.store(mutation_id, Ordering::Relaxed);
    }
    async fn set_pending_delta_seq(&self, _mutation_id: u64, _seq: u64) {}
    async fn reject(&self, mutation_id: u64) {
        self.rejected
            .lock()
            .expect("rejected lock")
            .push(mutation_id);
    }
    async fn reject_with_policy(
        &self,
        mutation_id: u64,
        _hint: &nodedb_types::sync::compensation::CompensationHint,
    ) {
        self.rejected
            .lock()
            .expect("rejected lock")
            .push(mutation_id);
    }
    async fn apply_remote_row(
        &self,
        msg: &nodedb_types::sync::wire::RowPushMsg,
    ) -> Result<(), nodedb_types::error::NodeDbError> {
        if self.refuse_rows.load(Ordering::Relaxed) {
            return Err(nodedb_types::error::NodeDbError::serialization(
                "msgpack",
                "mock refuses every row",
            ));
        }
        self.applied_rows.lock().expect("applied_rows lock").push((
            msg.collection.clone(),
            msg.document_id.clone(),
            msg.op,
        ));
        Ok(())
    }

    async fn import_remote(
        &self,
        collection: &str,
        data: &[u8],
        _row_intervals: &[nodedb_types::sync::wire::RowValidInterval],
    ) -> Result<(), nodedb_types::error::NodeDbError> {
        if self.refuse_imports.load(Ordering::Relaxed) {
            return Err(nodedb_types::error::NodeDbError::storage(
                "mock refuses every delta",
            ));
        }
        self.imported
            .lock()
            .expect("imported lock")
            .push((collection.to_string(), data.to_vec()));
        Ok(())
    }
    async fn apply_shape_snapshot(
        &self,
        collection: &str,
        rows: Vec<nodedb_lite::sync::shape_snapshot::SnapshotRow>,
        scope: &nodedb_lite::sync::shape_snapshot::ShapeRowScope,
    ) -> Result<
        nodedb_lite::sync::shape_snapshot::ShapeSnapshotApplied,
        nodedb_types::error::NodeDbError,
    > {
        let applied = rows.len();
        self.snapshot_scopes
            .lock()
            .expect("snapshot scopes lock")
            .push(scope.clone());
        self.snapshots.lock().expect("snapshots lock").push((
            collection.to_string(),
            rows.into_iter().map(|row| row.id).collect(),
        ));
        Ok(nodedb_lite::sync::shape_snapshot::ShapeSnapshotApplied {
            applied,
            removed: 0,
        })
    }
    async fn import_definition(&self, _msg: &nodedb_types::sync::wire::DefinitionSyncMsg) {}
    async fn import_collection_schema(
        &self,
        msg: &nodedb_types::sync::wire::CollectionSchemaSyncMsg,
    ) {
        self.imported_schemas
            .lock()
            .expect("imported_schemas lock")
            .push(msg.descriptor.name.clone());
    }
    async fn handle_array_delta(
        &self,
        _msg: &nodedb_types::sync::wire::ArrayDeltaMsg,
    ) -> Option<nodedb_types::sync::wire::ArrayAckMsg> {
        None
    }
    async fn handle_array_delta_batch(
        &self,
        _msg: &nodedb_types::sync::wire::ArrayDeltaBatchMsg,
    ) -> Option<nodedb_types::sync::wire::ArrayAckMsg> {
        None
    }
    async fn handle_array_reject(
        &self,
        msg: &nodedb_types::sync::wire::ArrayRejectMsg,
    ) -> Option<nodedb_types::sync::wire::ArrayCatchupRequestMsg> {
        self.array.reject(msg)
    }
    async fn handle_array_snapshot(&self, msg: &nodedb_types::sync::wire::ArraySnapshotMsg) {
        self.array.record_header(msg);
    }
    async fn handle_array_snapshot_chunk(
        &self,
        msg: &nodedb_types::sync::wire::ArraySnapshotChunkMsg,
    ) -> Option<nodedb_types::sync::wire::ArrayAckMsg> {
        self.array.record_chunk(msg)
    }
    fn begin_array_catchup(&self) -> Vec<nodedb_types::sync::wire::ArrayCatchupRequestMsg> {
        self.array.begin_catchup()
    }
    fn hold_array_catchup(&self) -> Vec<nodedb_types::sync::wire::ArrayCatchupRequestMsg> {
        self.array.hold_catchup()
    }
    async fn pending_array_ops(
        &self,
        after: Option<nodedb_array::sync::hlc::Hlc>,
        limit: usize,
    ) -> Result<Vec<PendingArrayOp>, LiteError> {
        Ok(self.array.pending_after(after, limit))
    }
    async fn persist_array_op_seq(&self, op: &PendingArrayOp) -> Result<(), LiteError> {
        self.array.persist_seq(op);
        Ok(())
    }
    async fn retire_array_ops(
        &self,
        hlcs: &[nodedb_array::sync::hlc::Hlc],
    ) -> Result<(), LiteError> {
        self.array.retire(hlcs);
        Ok(())
    }
    fn array_schema_announce(
        &self,
        array: &str,
    ) -> Result<Option<nodedb_types::sync::wire::ArraySchemaSyncMsg>, LiteError> {
        Ok(self.array.schema(array))
    }

    async fn pending_columnar_batches(
        &self,
    ) -> Result<Vec<(Vec<u8>, PendingColumnarEntry)>, LiteError> {
        Ok(Vec::new())
    }
    async fn stamp_columnar_batch(
        &self,
        _key: &[u8],
        _batch: &mut PendingColumnarEntry,
    ) -> Result<bool, LiteError> {
        // The mock holds no pending columnar entries, so the transport never
        // stamps one.
        Ok(true)
    }
    async fn mark_columnar_batch_in_flight(
        &self,
        _batch: &PendingColumnarEntry,
    ) -> Result<(), LiteError> {
        Ok(())
    }
    async fn acknowledge_columnar_batch(
        &self,
        _batch_id: u64,
        _collection: &str,
        _applied_seq: u64,
    ) -> Result<(), LiteError> {
        Ok(())
    }

    async fn pending_vector_operations(
        &self,
    ) -> Result<Vec<nodedb_lite::sync::outbound::vector::PendingVectorOperation>, LiteError> {
        Ok(self.vector.pending(nodedb_lite::sync::PUSH_DRAIN_LIMIT))
    }
    async fn stamp_vector_operation(
        &self,
        operation: &mut nodedb_lite::sync::outbound::vector::PendingVectorOperation,
    ) -> Result<bool, LiteError> {
        self.vector.stamp(operation)
    }
    async fn mark_vector_operation_in_flight(
        &self,
        operation: &nodedb_lite::sync::outbound::vector::PendingVectorOperation,
    ) -> Result<(), LiteError> {
        self.vector.mark(operation)
    }
    async fn acknowledge_vector_operation(
        &self,
        namespace: nodedb_types::Namespace,
        batch_id: u64,
        collection: &str,
        applied_seq: u64,
    ) -> Result<(), LiteError> {
        self.vector
            .retire(namespace, batch_id, collection, applied_seq)
    }

    async fn pending_fts_operations(
        &self,
    ) -> Result<Vec<nodedb_lite::sync::outbound::fts::PendingFtsOperation>, LiteError> {
        Ok(self.fts.pending(nodedb_lite::sync::PUSH_DRAIN_LIMIT))
    }
    async fn stamp_fts_operation(
        &self,
        operation: &mut nodedb_lite::sync::outbound::fts::PendingFtsOperation,
    ) -> Result<bool, LiteError> {
        self.fts.stamp(operation)
    }
    async fn mark_fts_operation_in_flight(
        &self,
        operation: &nodedb_lite::sync::outbound::fts::PendingFtsOperation,
    ) -> Result<(), LiteError> {
        self.fts.mark(operation)
    }
    async fn acknowledge_fts_operation(
        &self,
        namespace: nodedb_types::Namespace,
        batch_id: u64,
        collection: &str,
        applied_seq: u64,
    ) -> Result<(), LiteError> {
        self.fts
            .retire(namespace, batch_id, collection, applied_seq)
    }

    async fn pending_spatial_inserts(&self) -> Vec<(Vec<u8>, PendingSpatialInsert)> {
        Vec::new()
    }
    async fn mark_spatial_insert_in_flight(&self, _batch_id: u64, _durable_key: Vec<u8>) {}
    async fn in_flight_spatial_insert(
        &self,
        _batch_id: u64,
    ) -> Result<Option<PendingSpatialInsert>, LiteError> {
        Ok(None)
    }
    async fn ack_spatial_insert_in_flight(&self, _batch_id: u64) -> Result<(), LiteError> {
        Ok(())
    }
    async fn acknowledge_spatial_insert(&self, _durable_key: Vec<u8>) {}

    async fn pending_spatial_deletes(&self) -> Vec<(Vec<u8>, PendingSpatialDelete)> {
        Vec::new()
    }
    async fn mark_spatial_delete_in_flight(&self, _batch_id: u64, _durable_key: Vec<u8>) {}
    async fn in_flight_spatial_delete(
        &self,
        _batch_id: u64,
    ) -> Result<Option<PendingSpatialDelete>, LiteError> {
        Ok(None)
    }
    async fn ack_spatial_delete_in_flight(&self, _batch_id: u64) -> Result<(), LiteError> {
        Ok(())
    }
    async fn acknowledge_spatial_delete(&self, _durable_key: Vec<u8>) {}

    async fn pending_timeseries_batches(
        &self,
    ) -> Result<Vec<(Vec<u8>, PendingTimeseriesBatch)>, LiteError> {
        Ok(Vec::new())
    }
    async fn stamp_timeseries_batch(
        &self,
        _key: &[u8],
        batch: &mut PendingTimeseriesBatch,
    ) -> Result<bool, LiteError> {
        batch.seq = 1;
        Ok(true)
    }
    async fn mark_timeseries_batch_in_flight(
        &self,
        _batch: &PendingTimeseriesBatch,
    ) -> Result<(), LiteError> {
        Ok(())
    }
    async fn acknowledge_timeseries_batch(
        &self,
        _batch_id: u64,
        _collection: &str,
        _applied_seq: u64,
    ) -> Result<(), LiteError> {
        Ok(())
    }
    async fn clear_engine_in_flight(&self) {
        self.vector.clear_in_flight();
        self.fts.clear_in_flight();
        self.in_flight_clears.fetch_add(1, Ordering::Relaxed);
        self.kv_in_flight.lock().expect("kv_in_flight lock").clear();
    }

    async fn pending_kv_writes(&self) -> Result<Vec<(Vec<u8>, PendingKvWrite)>, LiteError> {
        let in_flight = self.kv_in_flight.lock().expect("kv_in_flight lock").clone();
        let retired = self.kv_retired.lock().expect("kv_retired lock").clone();
        Ok(self
            .kv_pending
            .lock()
            .expect("kv_pending lock")
            .iter()
            .filter(|(key, _)| {
                let id = u64::from_be_bytes(key.as_slice().try_into().expect("8-byte key"));
                !in_flight.contains(&id) && !retired.contains(&id)
            })
            .cloned()
            .collect())
    }
    async fn stamp_kv_write(
        &self,
        key: &[u8],
        write: &mut PendingKvWrite,
    ) -> Result<bool, LiteError> {
        if write.seq == 0 {
            write.seq = 1;
        }
        let mut pending = self.kv_pending.lock().expect("kv_pending lock");
        if let Some(entry) = pending.iter_mut().find(|(k, _)| k.as_slice() == key) {
            entry.1 = write.clone();
        }
        Ok(true)
    }
    async fn mark_kv_write_in_flight(&self, write: &PendingKvWrite) -> Result<(), LiteError> {
        let batch_id = write.batch_id;
        self.kv_in_flight
            .lock()
            .expect("kv_in_flight lock")
            .push(batch_id);
        Ok(())
    }
    async fn retire_kv_write(
        &self,
        batch_id: u64,
        collection: &str,
        applied_seq: u64,
    ) -> Result<(), LiteError> {
        self.record_stream_ack(
            nodedb_types::sync::wire::stream_id_for(
                nodedb_types::sync::wire::EngineKind::Kv,
                collection,
            ),
            applied_seq,
        )
        .await;
        self.kv_in_flight
            .lock()
            .expect("kv_in_flight lock")
            .retain(|id| *id != batch_id);
        self.kv_retired
            .lock()
            .expect("kv_retired lock")
            .push(batch_id);
        Ok(())
    }

    async fn persist_producer_state(&self, _producer_id: u64, _accepted_epoch: u64) {}
    async fn load_producer_state(&self) -> (u64, u64) {
        (0, 0)
    }
    async fn next_stream_seq(&self, _stream_id: u64) -> Result<u64, LiteError> {
        Ok(1)
    }
    async fn record_stream_ack(&self, stream_id: u64, applied_seq: u64) {
        self.stream_acks
            .lock()
            .expect("stream_acks lock")
            .push((stream_id, applied_seq));
    }

    async fn get_collection_meta(&self, name: &str) -> Option<CollectionMeta> {
        self.collection_metas
            .lock()
            .expect("collection_metas lock")
            .get(name)
            .cloned()
    }

    fn collection_schema_versions(&self) -> std::collections::HashMap<String, u64> {
        self.collection_metas
            .lock()
            .expect("collection_metas lock")
            .iter()
            .map(|(name, meta)| (name.clone(), meta.descriptor_version.max(1)))
            .collect()
    }

    async fn load_collection_incarnations(
        &self,
    ) -> std::collections::HashMap<String, nodedb_types::hlc::Hlc> {
        self.incarnations.lock().expect("incarnations lock").clone()
    }
    async fn pending_collection_reannouncements(&self) -> Vec<String> {
        self.reannouncements
            .lock()
            .expect("reannouncements lock")
            .iter()
            .cloned()
            .collect()
    }
    async fn persist_collection_incarnation(
        &self,
        collection: &str,
        incarnation: Option<nodedb_types::hlc::Hlc>,
    ) -> Result<(), nodedb_types::error::NodeDbError> {
        let mut reannouncements = self.reannouncements.lock().expect("reannouncements lock");
        if incarnation.is_none() {
            reannouncements.insert(collection.to_string());
        } else {
            reannouncements.remove(collection);
        }
        let mut stored = self.incarnations.lock().expect("incarnations lock");
        match incarnation {
            Some(hlc) => stored.insert(collection.to_string(), hlc),
            None => stored.remove(collection),
        };
        Ok(())
    }
    async fn drop_collection_sync_state(
        &self,
        collection: &str,
    ) -> Result<usize, nodedb_types::error::NodeDbError> {
        self.dropped_collections
            .lock()
            .expect("dropped_collections lock")
            .push(collection.to_string());
        let mut pending = self.pending.lock().expect("pending lock");
        let before = pending.len();
        pending.retain(|delta| delta.collection != collection);
        Ok(before - pending.len())
    }

    async fn persist_spatial_insert_seq(
        &self,
        _key: &[u8],
        _insert: &PendingSpatialInsert,
    ) -> Result<(), LiteError> {
        Ok(())
    }
    async fn persist_spatial_delete_seq(
        &self,
        _key: &[u8],
        _delete: &PendingSpatialDelete,
    ) -> Result<(), LiteError> {
        Ok(())
    }
}

#[async_trait::async_trait]
impl SyncCatchUpDelegate for MockDelegate {
    async fn purge_collection(
        &self,
        purge: &nodedb_types::sync::wire::CollectionPurgedMsg,
    ) -> Result<(), nodedb_types::error::NodeDbError> {
        self.purged
            .lock()
            .expect("purged lock")
            .push(purge.name.clone());
        self.incarnations
            .lock()
            .expect("incarnations lock")
            .remove(&purge.name);
        self.pending
            .lock()
            .expect("pending lock")
            .retain(|delta| delta.collection != purge.name);
        Ok(())
    }
    async fn drop_collection_local_state(
        &self,
        collection: &str,
    ) -> Result<(), nodedb_types::error::NodeDbError> {
        self.local_state_drops
            .lock()
            .expect("local_state_drops lock")
            .push(collection.to_string());
        self.incarnations
            .lock()
            .expect("incarnations lock")
            .remove(collection);
        Ok(())
    }
    async fn load_server_watermark(&self) -> u64 {
        self.server_watermark.load(Ordering::SeqCst)
    }
    async fn persist_server_watermark(
        &self,
        watermark: u64,
    ) -> Result<(), nodedb_types::error::NodeDbError> {
        self.server_watermark.store(watermark, Ordering::SeqCst);
        Ok(())
    }
    async fn load_shapes(&self) -> Vec<nodedb_types::sync::shape::ShapeDefinition> {
        self.persisted_shapes
            .lock()
            .expect("persisted_shapes lock")
            .clone()
    }
    async fn persist_shapes(
        &self,
        shapes: &[nodedb_types::sync::shape::ShapeDefinition],
    ) -> Result<(), nodedb_types::error::NodeDbError> {
        *self.persisted_shapes.lock().expect("persisted_shapes lock") = shapes.to_vec();
        Ok(())
    }
}

#[async_trait::async_trait]
impl SyncArrayCatchUpDelegate for MockDelegate {
    fn array_catchup_sent(&self, array: &str, request_id: u64) {
        self.array
            .record_catchup_event(format!("sent:{array}:{request_id}"));
    }
    async fn handle_array_catchup_complete(
        &self,
        msg: &nodedb_types::sync::wire::ArrayCatchupCompleteMsg,
    ) {
        self.array
            .record_catchup_event(format!("complete:{}:{:?}", msg.array, msg.request_id));
    }
    fn handle_array_catchup_refused(
        &self,
        msg: &nodedb_types::sync::wire::ArrayAdvisoryRefusedMsg,
    ) {
        self.array
            .record_catchup_event(format!("refused:{}:{:?}", msg.array, msg.request_id));
    }
}
