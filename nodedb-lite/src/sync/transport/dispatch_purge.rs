//! `CollectionPurged` and `DatabaseResync` from Origin.
//!
//! Origin sends both ahead of the `HandshakeAck` of a reconnecting replica,
//! for the purges it missed. Origin also sends a `CollectionPurged` to an
//! online replica. The replica applies each durably before it persists the
//! ack's watermark, so a crash in between replays the same frames.

use std::sync::Arc;

use nodedb_types::sync::wire::{CollectionPurgedMsg, DatabaseResyncMsg};

use crate::error::LiteError;
use crate::sync::client::SyncClient;
use crate::sync::delegate::SyncDelegate;

/// Drop the local state of the collection a purge names, unless the replica
/// holds a later incarnation of the name.
pub(super) async fn apply_collection_purged(
    client: &SyncClient,
    delegate: &Arc<dyn SyncDelegate>,
    purge: &CollectionPurgedMsg,
) -> Result<(), LiteError> {
    if !client.purge_applies(&purge.name, purge.incarnation).await {
        tracing::info!(
            collection = %purge.name,
            purge_index = purge.purge_index,
            "CollectionPurged names an earlier incarnation than the one held; kept"
        );
        return Ok(());
    }
    delegate
        .purge_collection(purge)
        .await
        .map_err(|error| LiteError::Sync {
            detail: format!(
                "purge of collection '{}' at position {} failed: {error}; the next handshake \
                 replays it",
                purge.name, purge.purge_index
            ),
        })?;
    client.evict_collection(&purge.name).await;
    persist_shape_set(client, delegate).await;
    tracing::info!(
        collection = %purge.name,
        purge_index = purge.purge_index,
        "collection purged on Origin; local state dropped"
    );
    Ok(())
}

/// Drop the local state of every collection the replica holds, and keep its
/// shape definitions for the subscribes of the session.
pub(super) async fn apply_database_resync(
    client: &SyncClient,
    delegate: &Arc<dyn SyncDelegate>,
    resync: &DatabaseResyncMsg,
) -> Result<(), LiteError> {
    tracing::warn!(
        reason = ?resync.reason,
        "Origin cannot name every purge this replica missed; dropping the database's \
         local state"
    );
    for collection in client.held_collections().await {
        delegate
            .drop_collection_local_state(&collection)
            .await
            .map_err(|error| LiteError::Sync {
                detail: format!(
                    "database resync could not drop collection '{collection}': {error}; the \
                     next handshake resyncs again"
                ),
            })?;
        client.forget_collection_tracking(&collection).await;
    }
    // Every connect subscribes every shape after the catch-up frames, so a
    // resync ahead of the ack needs no queue of its own. One received later
    // owes the subscribes now.
    client.owe_every_shape_subscribe().await;
    Ok(())
}

/// Persist the shape set after a change to it. A failed write keeps the
/// earlier set, and the next connect re-subscribes it.
pub(super) async fn persist_shape_set(client: &SyncClient, delegate: &Arc<dyn SyncDelegate>) {
    let _shape_guard = client.lock_shapes().await;
    if let Err(error) = delegate
        .persist_shapes_unlocked(&client.shape_definitions().await)
        .await
    {
        tracing::error!(%error, "shape set not persisted after a change");
    }
}
