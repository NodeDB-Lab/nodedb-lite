//! `SyncClient` struct, constructors, and simple accessors.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use tokio::sync::Mutex;

use nodedb_types::sync::wire::{ArrayAckMsg, ArrayCatchupRequestMsg, RowPushRejectMsg};

/// Pending array acks keyed by array name.
///
/// Holding one entry per array name (the highest-HLC ack seen for that array)
/// is sufficient to advance Origin's GC frontier: Origin only needs to know the
/// highest durable HLC per replica per array, not every intermediate ack.
type PendingArrayAcks = std::collections::HashMap<String, ArrayAckMsg>;

/// Pending array catch-up requests keyed by array name, sent in name order.
type PendingArrayCatchups = std::collections::BTreeMap<String, ArrayCatchupRequestMsg>;

/// What one in-flight mutation targets: collection, document id, and the
/// collection incarnation it was stamped with.
pub(super) type DeltaTarget = (String, String, Hlc);

use nodedb_types::hlc::Hlc;

use super::announce::AnnounceTracker;
use super::array_push::ArrayPushWindow;
use super::config::{SyncConfig, SyncState};
use super::status::SyncFaults;
use crate::sync::clock::VectorClock;
use crate::sync::compensation::{CompensationHandler, CompensationRegistry};
use crate::sync::flow_control::{FlowControlConfig, FlowController, SyncMetrics};
use crate::sync::shapes::ShapeManager;

/// Sync client — manages the WebSocket connection to Origin.
///
/// The client runs as a background Tokio task. It:
/// 1. Connects to Origin via WebSocket
/// 2. Sends handshake with JWT + vector clock + shape subscriptions
/// 3. Pushes accumulated CRDT deltas
/// 4. Receives shape snapshots and incremental deltas
/// 5. Handles rejections via CompensationRegistry
/// 6. Auto-reconnects with exponential backoff on disconnect
pub struct SyncClient {
    pub(super) config: SyncConfig,
    pub(super) state: Arc<Mutex<SyncState>>,
    pub(super) clock: Arc<Mutex<VectorClock>>,
    pub(super) shapes: Arc<Mutex<ShapeManager>>,
    pub(super) compensation: Arc<CompensationRegistry>,
    /// Session ID assigned by Origin after handshake.
    pub(super) session_id: Arc<Mutex<Option<String>>>,
    /// Sequence tracker: per-shape, the last LSN received from Origin.
    pub(super) last_seen_lsn: Arc<Mutex<std::collections::HashMap<String, u64>>>,
    /// The shape resyncs this session owes Origin or awaits an answer to.
    pub(super) resyncs: Arc<Mutex<super::resync_queue::ResyncQueue>>,
    /// Flow controller: in-flight window, adaptive batch sizing, queue bounds.
    pub(super) flow: Arc<Mutex<FlowController>>,
    /// Sync metrics: atomic counters for monitoring.
    pub(super) metrics: Arc<SyncMetrics>,
    /// Active JWT token (initialized from `config.jwt_token`, updated by refresh).
    pub(super) current_token: Arc<Mutex<String>>,
    /// Token fetched by `initiate_token_refresh` awaiting `TokenRefreshAck`.
    pub(super) pending_refresh_token: Arc<Mutex<Option<String>>>,
    /// Token staged via `update_token`, awaiting `TokenRefresh` or next connect.
    pub(super) pending_manual_token: Arc<Mutex<Option<String>>>,
    /// Whether the last handshake failed for non-fork/non-version reasons (likely auth).
    pub(super) handshake_auth_rejected: Arc<AtomicBool>,
    /// Timestamp (epoch ms) when the current JWT was set (for proactive refresh).
    pub(super) token_set_at_ms: Arc<Mutex<u64>>,
    /// Whether a token refresh is currently in-flight.
    pub(super) token_refresh_pending: Arc<Mutex<bool>>,
    /// Whether delta push is paused due to auth failure (awaiting refresh).
    pub(super) push_paused_for_auth: Arc<Mutex<bool>>,
    /// Epoch-ms timestamp of the last token refresh attempt (successful or not).
    /// Used with `token_refresh_backoff_ms` to enforce a minimum retry interval.
    pub(super) token_last_attempt_ms: Arc<Mutex<u64>>,
    /// Current backoff delay (ms) before the next refresh attempt is allowed.
    /// Doubles on each consecutive failure (exponential), capped at 5 minutes.
    pub(super) token_refresh_backoff_ms: Arc<Mutex<u64>>,
    /// Pending array acks to send on the next push-loop tick, keyed by array name.
    ///
    /// Set by `dispatch_frame` when an `ArrayDelta` or `ArrayDeltaBatch` is
    /// successfully applied. Each entry holds the highest-HLC ack seen for that
    /// array since the last drain. The push loop drains all entries and transmits
    /// them to Origin to advance the GC frontier.
    pub(super) pending_array_ack: Arc<Mutex<PendingArrayAcks>>,
    /// `ArrayCatchupRequest` frames waiting for the next push tick, keyed by
    /// array name so a later request for an array replaces an unsent one.
    ///
    /// Filled once per session from the delegate's catch-up round, and again
    /// when Origin sends a `RetentionFloor` reject.
    pub(super) pending_array_catchups: Arc<Mutex<PendingArrayCatchups>>,
    /// Producer ID assigned by Origin in `HandshakeAckMsg`.
    ///
    /// Used to stamp outbound frames so Origin can route acks back to this
    /// producer. `None` until the first successful handshake.
    pub(super) producer_id: Arc<Mutex<Option<u64>>>,
    /// Accepted epoch echoed by Origin in `HandshakeAckMsg`.
    ///
    /// Confirms Origin accepted the epoch sent in our handshake. `None` until
    /// the first successful handshake.
    pub(super) accepted_epoch: Arc<Mutex<Option<u64>>>,
    /// Set to `true` when Origin returns `AckStatus::Fenced` on any frame.
    ///
    /// Means the producer epoch is stale and Origin has a newer epoch on record.
    /// The sync loop must disconnect and reconnect; on reconnect the handshake
    /// will present the persisted epoch (from storage) which Origin already
    /// accepted. If LiteIdentity bumps epoch only on db-open (not reconnect),
    /// the epoch stays the same across reconnects and will still be fenced.
    /// In that case the operator must restart the db process to mint a new epoch.
    pub(crate) fenced: Arc<AtomicBool>,
    /// Per-session `CollectionSchema` (opcode `0x13`) announce state: what
    /// was sent, what Origin answered, and the retry backoff of each
    /// retryable refusal. Reset on every accepted handshake.
    pub(super) announces: Arc<Mutex<AnnounceTracker>>,
    /// The incarnation Origin reported for each collection, by name. Loaded
    /// from storage on connect. Every CRDT delta for a collection states it.
    pub(super) incarnations: Arc<Mutex<std::collections::HashMap<String, Hlc>>>,
    /// Faults the application must act on. Read by `sync_faults`.
    pub(super) faults: Arc<Mutex<SyncFaults>>,
    /// Set by a `TokenRefreshRequired` hint, cleared once a `TokenRefresh`
    /// goes out.
    pub(super) token_refresh_requested: Arc<AtomicBool>,
    /// Highest `RowPushMsg.sequence` applied so far, keyed by
    /// `(peer_id, collection)`.
    ///
    /// Client → server writes are protected by Origin's `sync_admit` gate
    /// (producer/epoch/seq), but nothing symmetric exists for server →
    /// client `RowPush` frames. Without this, a re-delivered or
    /// out-of-order frame is applied blindly: a duplicate delete-then-push
    /// re-delivery can resurrect a row a later write already removed, and
    /// an out-of-order pair can leave a stale post-image as the winner.
    /// In-memory and per-connection is the right scope: Origin's fan-out
    /// is a live mpsc channel with no replay across reconnects, so there is
    /// nothing durable to reconcile against after a reconnect anyway.
    ///
    /// Nested by peer_id then collection (rather than a flat `(u64, String)`
    /// key) so the common case — checking the mark for a collection that is
    /// already tracked — looks it up by `&str` without allocating; a `String`
    /// is only allocated the first time a given collection is seen.
    pub(super) row_push_watermark:
        Arc<Mutex<std::collections::HashMap<u64, std::collections::HashMap<String, u64>>>>,
    /// What each pushed mutation targets:
    /// `mutation_id → (collection, document_id, collection_incarnation)`.
    ///
    /// `DeltaAckMsg` and `DeltaRejectMsg` identify a delta by mutation id
    /// alone, so this is the only way a rejection can be reported to the
    /// application against the row it refused. The incarnation tells a stale
    /// refusal for the held incarnation from one for an older incarnation.
    /// Entries are removed when the mutation is acknowledged or rejected, so
    /// the map tracks the in-flight window rather than growing with the
    /// session.
    pub(super) delta_targets: Arc<Mutex<std::collections::HashMap<u64, DeltaTarget>>>,
    /// `RowPushReject` frames waiting for the next push tick, one per
    /// `RowPush` this replica refused. Bounded by `ROW_PUSH_REJECT_CAP`.
    pub(super) pending_row_push_rejects: Arc<Mutex<Vec<RowPushRejectMsg>>>,
    /// Per-session array push state: the open delta window, schema
    /// announces, and ops held until the next session. Reset on connect.
    pub(super) array_push: Arc<Mutex<ArrayPushWindow>>,
    /// The `server_watermark` the next handshake names: the persisted one at
    /// connect, the new one once the handshake's purge frames applied.
    pub(super) server_watermark: Arc<Mutex<u64>>,
    /// The shape subscribes this session still owes Origin, with the
    /// backoff of each refused one.
    pub(super) shape_subscribes: Arc<Mutex<super::shape_subscribe::ShapeSubscribeQueue>>,
    /// Whether the persisted shape set joined the shape manager in this
    /// process.
    pub(super) shapes_loaded: Arc<AtomicBool>,
    /// Shape IDs unsubscribed locally whose `ShapeUnsubscribe` frame awaits push.
    pub(super) pending_shape_unsubscribes: Arc<Mutex<Vec<String>>>,
    /// Shared serialization lock with `NodeDbLite::shape_lock` (or local when standalone).
    pub(super) shape_lock: Arc<Mutex<()>>,
}

impl SyncClient {
    /// Create a new sync client (does not connect yet).
    ///
    /// The client holds no copy of the instance's identity. `lite_id`, `epoch`,
    /// and the Loro peer id are read from the delegate at the moment each frame
    /// is built, because all three change while a client is alive — a peer-id
    /// rotation or a fork recovery replaces them — and a cached copy would keep
    /// stamping outbound frames with the identity Origin just refused.
    pub fn new(config: SyncConfig) -> Self {
        Self::with_flow_control(config, FlowControlConfig::default())
    }

    /// Create a new sync client with custom flow control config.
    pub fn with_flow_control(config: SyncConfig, flow_config: FlowControlConfig) -> Self {
        let initial_token = config.jwt_token.clone();
        Self {
            config,
            state: Arc::new(Mutex::new(SyncState::Disconnected)),
            clock: Arc::new(Mutex::new(VectorClock::new())),
            shapes: Arc::new(Mutex::new(ShapeManager::new())),
            compensation: Arc::new(CompensationRegistry::new()),
            session_id: Arc::new(Mutex::new(None)),
            last_seen_lsn: Arc::new(Mutex::new(std::collections::HashMap::new())),
            resyncs: Arc::new(Mutex::new(super::resync_queue::ResyncQueue::default())),
            flow: Arc::new(Mutex::new(FlowController::new(flow_config))),
            metrics: Arc::new(SyncMetrics::new()),
            current_token: Arc::new(Mutex::new(initial_token)),
            pending_refresh_token: Arc::new(Mutex::new(None)),
            pending_manual_token: Arc::new(Mutex::new(None)),
            handshake_auth_rejected: Arc::new(AtomicBool::new(false)),
            token_set_at_ms: Arc::new(Mutex::new(crate::runtime::now_millis())),
            token_refresh_pending: Arc::new(Mutex::new(false)),
            push_paused_for_auth: Arc::new(Mutex::new(false)),
            pending_array_ack: Arc::new(Mutex::new(PendingArrayAcks::new())),
            pending_array_catchups: Arc::new(Mutex::new(PendingArrayCatchups::new())),
            producer_id: Arc::new(Mutex::new(None)),
            accepted_epoch: Arc::new(Mutex::new(None)),
            fenced: Arc::new(AtomicBool::new(false)),
            token_last_attempt_ms: Arc::new(Mutex::new(0)),
            token_refresh_backoff_ms: Arc::new(Mutex::new(
                crate::sync::client::token::TOKEN_REFRESH_MIN_BACKOFF_MS,
            )),
            announces: Arc::new(Mutex::new(AnnounceTracker::default())),
            incarnations: Arc::new(Mutex::new(std::collections::HashMap::new())),
            faults: Arc::new(Mutex::new(SyncFaults::default())),
            token_refresh_requested: Arc::new(AtomicBool::new(false)),
            row_push_watermark: Arc::new(Mutex::new(std::collections::HashMap::new())),
            delta_targets: Arc::new(Mutex::new(std::collections::HashMap::new())),
            pending_row_push_rejects: Arc::new(Mutex::new(Vec::new())),
            array_push: Arc::new(Mutex::new(ArrayPushWindow::default())),
            server_watermark: Arc::new(Mutex::new(0)),
            shape_subscribes: Arc::new(Mutex::new(
                super::shape_subscribe::ShapeSubscribeQueue::default(),
            )),
            shapes_loaded: Arc::new(AtomicBool::new(false)),
            pending_shape_unsubscribes: Arc::new(Mutex::new(Vec::new())),
            shape_lock: Arc::new(Mutex::new(())),
        }
    }

    /// Share `NodeDbLite`'s shape-set serialization lock so connect/purge
    /// reconciliation cannot interleave with `subscribe_shape`/`unsubscribe_shape`.
    pub(crate) fn with_shared_shape_lock(mut self, lock: Arc<Mutex<()>>) -> Self {
        self.shape_lock = lock;
        self
    }

    /// Current connection state.
    pub async fn state(&self) -> SyncState {
        *self.state.lock().await
    }

    /// Set the connection state.
    pub async fn set_state(&self, new_state: SyncState) {
        *self.state.lock().await = new_state;
    }

    /// Register a compensation handler.
    pub fn set_compensation_handler(&self, handler: Arc<dyn CompensationHandler>) {
        self.compensation.set_handler(handler);
    }

    /// Access the shape manager (for subscribing/unsubscribing).
    ///
    /// Every connect persists the shape set as it stands and subscribes
    /// each shape at Origin after the handshake. A shape added between
    /// connects is persisted and subscribed at the next one.
    pub fn shapes(&self) -> &Arc<Mutex<ShapeManager>> {
        &self.shapes
    }

    /// Access the vector clock.
    pub fn clock(&self) -> &Arc<Mutex<VectorClock>> {
        &self.clock
    }

    /// Access the compensation registry.
    pub fn compensation(&self) -> &Arc<CompensationRegistry> {
        &self.compensation
    }

    /// Access config.
    pub fn config(&self) -> &SyncConfig {
        &self.config
    }

    /// Access the flow controller.
    pub fn flow(&self) -> &Arc<Mutex<FlowController>> {
        &self.flow
    }

    /// Access the sync metrics.
    pub fn metrics(&self) -> &Arc<SyncMetrics> {
        &self.metrics
    }

    /// Producer ID assigned by Origin, or 0 if the handshake has not yet completed.
    pub async fn producer_id(&self) -> u64 {
        self.producer_id.lock().await.unwrap_or_default()
    }

    /// Accepted epoch echoed by Origin, or 0 if the handshake has not yet completed.
    pub async fn accepted_epoch(&self) -> u64 {
        self.accepted_epoch.lock().await.unwrap_or_default()
    }

    /// Store the server-assigned producer ID.
    pub(super) async fn set_producer_id(&self, id: u64) {
        *self.producer_id.lock().await = Some(id);
    }

    /// Store the accepted epoch echoed by Origin.
    pub(super) async fn set_accepted_epoch(&self, epoch: u64) {
        *self.accepted_epoch.lock().await = Some(epoch);
    }

    /// Load producer state (producer_id + accepted_epoch) from previously
    /// persisted values. Called on reconnect so the client knows its identity
    /// before the next handshake.
    pub async fn load_producer_state(&self, producer_id: u64, accepted_epoch: u64) {
        *self.producer_id.lock().await = Some(producer_id);
        *self.accepted_epoch.lock().await = Some(accepted_epoch);
    }

    /// Whether Origin fenced this producer.
    ///
    /// When `true`, the sync loop should disconnect and reconnect. The epoch
    /// is only bumped on db-open (via `LiteIdentity`), so reconnecting
    /// alone does not change the epoch. A fenced producer requires the
    /// operator to restart the process to mint a fresh epoch.
    pub fn is_fenced(&self) -> bool {
        self.fenced.load(Ordering::Acquire)
    }

    /// Mark this producer as fenced by Origin.
    ///
    /// Also unsets the `push_paused_for_auth` flag so the disconnect path is
    /// not confused with an auth-pause: fencing is a permanent producer-epoch
    /// rejection, not a token issue.
    pub fn set_fenced(&self) {
        self.fenced.store(true, Ordering::Release);
        tracing::error!(
            "producer epoch fenced by Origin — this producer's epoch is stale; \
             process restart required to mint a new epoch"
        );
    }

    /// Clear the fenced flag. Called on reconnect so the client can attempt
    /// re-registration; if Origin still fences it the flag is set again.
    pub fn clear_fenced(&self) {
        self.fenced.store(false, Ordering::Release);
    }

    /// Access the per-session array push state.
    pub(crate) fn array_push(&self) -> &Arc<Mutex<ArrayPushWindow>> {
        &self.array_push
    }

    /// Returns true when this row push should be applied.
    ///
    /// Every client → server engine path is protected by Origin's
    /// `sync_admit` gate (producer/epoch/seq); there is no equivalent for
    /// server → client `RowPush` frames. Without this gate, a re-delivered
    /// frame is applied unconditionally: a duplicate delivery of a stale
    /// post-image can resurrect a row a later, un-replayed write already
    /// deleted, and an out-of-order pair can leave the older post-image as
    /// the final state.
    ///
    /// `sequence == 0` is the unsequenced sentinel — it mirrors how Origin
    /// treats `producer_id == 0` as unidentified in `sync_gate.rs`, marking
    /// DDL-managed system rows (retention policies, alerts) that were never
    /// assigned a per-collection sequence. Such a frame carries no ordering
    /// information to dedup against, so it is always applied and never
    /// allowed to move the watermark (doing so would let a later
    /// legitimately-sequenced frame for the same collection be skipped as
    /// "stale").
    pub async fn admit_row_push(&self, peer_id: u64, collection: &str, sequence: u64) -> bool {
        if sequence == 0 {
            return true;
        }

        let mut watermark = self.row_push_watermark.lock().await;
        let per_collection = watermark.entry(peer_id).or_default();
        let mark = per_collection.get(collection).copied().unwrap_or(0);

        if sequence <= mark {
            tracing::debug!(
                peer_id,
                collection,
                sequence,
                watermark = mark,
                "RowPush: sequence at or below high-water mark, skipping duplicate/stale frame"
            );
            return false;
        }

        match per_collection.get_mut(collection) {
            Some(mark) => *mark = sequence,
            None => {
                per_collection.insert(collection.to_string(), sequence);
            }
        }
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn make_config() -> SyncConfig {
        SyncConfig::new("wss://localhost:9090/sync", "test.jwt.token")
    }

    #[tokio::test]
    async fn initial_state_is_disconnected() {
        let client = SyncClient::new(make_config());
        assert_eq!(client.state().await, SyncState::Disconnected);
    }

    /// A re-delivered frame at the same sequence must be admitted once, not
    /// twice — otherwise Origin re-sending an already-applied RowPush (e.g.
    /// after a reconnect) would re-apply a stale post-image on top of newer
    /// local state.
    #[tokio::test]
    async fn duplicate_sequence_is_admitted_once() {
        let client = SyncClient::new(make_config());

        assert!(client.admit_row_push(1, "orders", 5).await);
        assert!(
            !client.admit_row_push(1, "orders", 5).await,
            "duplicate sequence must be admitted exactly once"
        );
    }

    /// A lower sequence arriving after a higher one is a stale/out-of-order
    /// re-delivery and must be refused, or it would leave an older post-image
    /// as the final applied state.
    #[tokio::test]
    async fn lower_sequence_after_higher_is_refused() {
        let client = SyncClient::new(make_config());

        assert!(client.admit_row_push(1, "orders", 10).await);
        assert!(!client.admit_row_push(1, "orders", 3).await);
    }

    /// The watermark is keyed per `(peer_id, collection)`, not globally — two
    /// different collections reusing the same sequence number (each has its
    /// own monotonic counter on Origin) must both be admitted.
    #[tokio::test]
    async fn same_sequence_different_collections_both_admitted() {
        let client = SyncClient::new(make_config());

        assert!(client.admit_row_push(1, "orders", 1).await);
        assert!(
            client.admit_row_push(1, "invoices", 1).await,
            "a shared sequence number across distinct collections must not collide in the gate"
        );
    }

    /// `sequence == 0` is the unsequenced sentinel for DDL-managed system rows.
    /// It carries no ordering information, so it must always be admitted and
    /// must never move the watermark for its collection.
    #[tokio::test]
    async fn unsequenced_frames_always_admit_and_never_gate() {
        let client = SyncClient::new(make_config());

        assert!(client.admit_row_push(1, "system_alerts", 0).await);
        assert!(client.admit_row_push(1, "system_alerts", 0).await);
        assert!(
            client.admit_row_push(1, "system_alerts", 1).await,
            "sequence-0 frames must always admit and must not block a later sequenced frame"
        );
    }
}
