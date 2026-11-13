//! Shape snapshots and collection resyncs from Origin, applied to the
//! replica's rows.

use std::sync::Arc;

use nodedb_types::sync::wire::{CollectionResyncMsg, ShapeSnapshotMsg};

use crate::sync::client::SyncClient;
use crate::sync::delegate::SyncDelegate;
use crate::sync::shape_snapshot::{ShapeRowScope, decode_snapshot_rows};

/// Replace a held document shape's rows with the snapshot Origin sent.
///
/// `ShapeSnapshotMsg` carries no collection of its own, so it is resolved
/// from the subscription the snapshot answers. A vector, graph or array
/// snapshot carries no row set of a collection, and an unknown shape_id
/// speaks for no row: neither touches any document. A payload that does not
/// split into rows changes nothing.
pub(super) async fn apply_shape_snapshot(
    client: &SyncClient,
    delegate: &Arc<dyn SyncDelegate>,
    snapshot: &ShapeSnapshotMsg,
) {
    let scoped = {
        let shapes = client.shapes().lock().await;
        ShapeRowScope::for_snapshot(&snapshot.shape_id, shapes.active_definitions())
    };
    let Some((collection, scope)) = scoped else {
        tracing::debug!(
            shape_id = %snapshot.shape_id,
            "ShapeSnapshot names no held document shape; no row applied"
        );
        return;
    };
    let rows = match decode_snapshot_rows(&snapshot.data) {
        Ok(rows) => rows,
        Err(error) => {
            tracing::error!(
                shape_id = %snapshot.shape_id,
                %collection,
                %error,
                "ShapeSnapshot payload does not split into rows; the replica is unchanged"
            );
            return;
        }
    };
    match delegate
        .apply_shape_snapshot(&collection, rows, &scope)
        .await
    {
        Ok(applied) => tracing::info!(
            shape_id = %snapshot.shape_id,
            %collection,
            applied = applied.applied,
            removed = applied.removed,
            "shape snapshot applied"
        ),
        Err(error) => tracing::error!(
            shape_id = %snapshot.shape_id,
            %collection,
            %error,
            "shape snapshot apply failed part way; the next resync replaces the shape again"
        ),
    }
}

/// Replace a whole collection's rows with the resync Origin sent.
///
/// Origin sends one after its push queue for this session dropped rows of
/// the collection. The resync covers every shape this replica holds on it,
/// so every local row of the collection it lacks leaves, unless a local
/// write of it still waits to reach Origin. A payload that does not split
/// into rows changes nothing.
pub(super) async fn apply_collection_resync(
    delegate: &Arc<dyn SyncDelegate>,
    resync: &CollectionResyncMsg,
) {
    let rows = match decode_snapshot_rows(&resync.data) {
        Ok(rows) => rows,
        Err(error) => {
            tracing::error!(
                collection = %resync.collection,
                %error,
                "CollectionResync payload does not split into rows; the replica is unchanged"
            );
            return;
        }
    };
    match delegate
        .apply_shape_snapshot(&resync.collection, rows, &ShapeRowScope::whole_collection())
        .await
    {
        Ok(applied) => tracing::info!(
            collection = %resync.collection,
            applied = applied.applied,
            removed = applied.removed,
            "collection resync applied"
        ),
        Err(error) => tracing::error!(
            collection = %resync.collection,
            %error,
            "collection resync apply failed part way; the next resync replaces the collection \
             again"
        ),
    }
}
