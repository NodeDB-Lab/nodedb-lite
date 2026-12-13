//! `SyncCatchUpDelegate` — what the transport persists across sessions to
//! catch up after an offline period: collection purges, the sync watermark,
//! and the shape set it re-subscribes on every connect.
//!
//! A supertrait of [`SyncDelegate`](super::SyncDelegate), so the transport
//! reaches it through the same `Arc<dyn SyncDelegate>`.

use nodedb_types::error::NodeDbError;
use nodedb_types::sync::shape::ShapeDefinition;
use nodedb_types::sync::wire::CollectionPurgedMsg;

/// Purge catch-up, the sync watermark and the persisted shape set.
///
/// Called from inside a Tokio runtime, under the same contract as
/// [`SyncDelegate`](super::SyncDelegate).
#[async_trait::async_trait]
pub trait SyncCatchUpDelegate: Send + Sync + 'static {
    /// Apply a `CollectionPurged` Origin sent: drop every local state of the
    /// collection in every engine, its pending outbound writes and its
    /// incarnation, durably, then run the `on_collection_purged` handlers.
    /// Queues nothing for Origin. A repeat of the same purge drops nothing
    /// more, and runs the handlers again.
    async fn purge_collection(&self, purge: &CollectionPurgedMsg) -> Result<(), NodeDbError>;

    /// Drop every local state of `collection` as [`Self::purge_collection`]
    /// does, without running the handlers. A `DatabaseResync` calls it for
    /// every collection the replica holds: the collection can still exist on
    /// Origin.
    async fn drop_collection_local_state(&self, collection: &str) -> Result<(), NodeDbError>;

    /// The `server_watermark` last persisted. `0` on a first run.
    async fn load_server_watermark(&self) -> u64;

    /// Persist the `server_watermark` of a handshake whose purge frames this
    /// replica applied, so the next handshake names it.
    async fn persist_server_watermark(&self, watermark: u64) -> Result<(), NodeDbError>;

    /// The shape set last persisted. Empty on a first run.
    async fn load_shapes(&self) -> Vec<ShapeDefinition>;

    /// Replace the persisted shape set with `shapes`. Every connect
    /// re-subscribes the persisted set, so a restart loses no subscription.
    async fn persist_shapes(&self, shapes: &[ShapeDefinition]) -> Result<(), NodeDbError>;

    /// Variant of [`Self::load_shapes`] for callers already holding the
    /// shape-set serialization lock.
    #[doc(hidden)]
    async fn load_shapes_unlocked(&self) -> Vec<ShapeDefinition> {
        self.load_shapes().await
    }

    /// Variant of [`Self::persist_shapes`] for callers already holding the
    /// shape-set serialization lock.
    #[doc(hidden)]
    async fn persist_shapes_unlocked(&self, shapes: &[ShapeDefinition]) -> Result<(), NodeDbError> {
        self.persist_shapes(shapes).await
    }
}
