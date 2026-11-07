//! `CollectionSchema`, `CollectionSchemaReject`, stale-incarnation delta
//! rejects, and `TokenRefreshRequired`.
//!
//! Origin answers every client announce with a `CollectionSchema` frame
//! carrying the collection's incarnation, or with a `CollectionSchemaReject`.
//! It also sends a `CollectionSchema` frame before a shape snapshot or an
//! outbound delta. Every `CollectionSchema` frame updates the held
//! incarnation the same way.
//!
//! Origin's contract for a recreated collection: drop the local state of the
//! collection and sync it again. Lite drops the local CRDT document and every
//! pending CRDT delta of the collection. It never rebases them onto the new
//! incarnation: they would bring rows of the dropped collection back.

use std::sync::Arc;

use nodedb_types::hlc::Hlc;
use nodedb_types::sync::wire::{
    CollectionSchemaRejectMsg, CollectionSchemaSyncMsg, DeltaRejectMsg, SyncFrame,
    TokenRefreshRequiredMsg,
};

use crate::sync::client::{IncarnationChange, SyncClient};
use crate::sync::delegate::SyncDelegate;

/// Apply a `CollectionSchema` frame: materialize the collection, and hold
/// the incarnation it reports.
///
/// A reported incarnation other than the held one means Origin dropped the
/// collection and created it again. The local state of the old incarnation
/// is dropped before the new one is held. If that drop fails, the old
/// incarnation stays held: no delta goes out under the new one, and the
/// next answer tries the drop again.
pub(super) async fn handle_collection_schema(
    client: &Arc<SyncClient>,
    delegate: &Arc<dyn SyncDelegate>,
    frame: &SyncFrame,
) {
    let Some(msg) = frame.decode_body::<CollectionSchemaSyncMsg>() else {
        tracing::warn!("CollectionSchema: failed to decode frame body");
        return;
    };
    let name = msg.descriptor.name.as_str();
    let reported = msg.creation_hlc;
    if reported == Hlc::ZERO {
        // Origin's frames always carry the incarnation. A frame without one
        // gives no value a delta can state.
        tracing::warn!(collection = %name, "CollectionSchema frame states no incarnation");
        delegate.import_collection_schema(&msg).await;
        return;
    }

    if let IncarnationChange::Replaced { held } = client.classify_incarnation(name, reported).await
    {
        tracing::warn!(
            collection = %name,
            held = ?held,
            reported = ?reported,
            "Origin dropped and created the collection again; dropping its local state"
        );
        if let Err(error) = delegate.drop_collection_sync_state(name).await {
            tracing::error!(
                collection = %name,
                %error,
                "dropping the local state of a recreated collection failed; its deltas stay held"
            );
            return;
        }
    }

    delegate.import_collection_schema(&msg).await;
    if let Err(error) = delegate
        .persist_collection_incarnation(name, Some(reported))
        .await
    {
        // The held value still serves this session. Without the stored one,
        // a restart cannot tell a recreated collection from a known one.
        tracing::error!(collection = %name, %error, "persisting the collection incarnation failed");
    }
    client.adopt_incarnation(name, reported).await;
}

/// Apply a `CollectionSchemaReject`: back off a retryable refusal, record a
/// permanent one as a fault.
pub(super) async fn handle_collection_schema_reject(client: &Arc<SyncClient>, frame: &SyncFrame) {
    let Some(reject) = frame.decode_body::<CollectionSchemaRejectMsg>() else {
        tracing::warn!("CollectionSchemaReject: failed to decode frame body");
        return;
    };
    client.record_schema_reject(&reject).await;
}

/// Apply a delta reject that names a stale collection incarnation.
///
/// When the delta stated the incarnation Lite holds, Origin holds another
/// one. Lite drops the collection's local CRDT state and pending deltas,
/// forgets the incarnation, and announces the collection again to learn the
/// current one. A reject for a delta stamped with an older incarnation
/// needs nothing: that state is already gone. Every reject still reaches the
/// application as a compensation event.
pub(super) async fn handle_incarnation_reject(
    client: &Arc<SyncClient>,
    delegate: &Arc<dyn SyncDelegate>,
    reject: &DeltaRejectMsg,
) {
    if let Some((collection, stamped)) = client.delta_target_incarnation(reject.mutation_id).await
        && client.collection_incarnation(&collection).await == Some(stamped)
    {
        match delegate.drop_collection_sync_state(&collection).await {
            Ok(dropped) => {
                tracing::warn!(
                    collection = %collection,
                    dropped,
                    "Origin holds another incarnation of the collection; dropped its local state"
                );
                if let Err(error) = delegate
                    .persist_collection_incarnation(&collection, None)
                    .await
                {
                    tracing::error!(
                        collection = %collection,
                        %error,
                        "removing the stale collection incarnation failed"
                    );
                }
                client.forget_incarnation(&collection).await;
            }
            Err(error) => tracing::error!(
                collection = %collection,
                %error,
                "dropping the local state of a stale collection failed; its deltas stay queued"
            ),
        }
    }
    client.handle_delta_reject(reject).await;
}

/// Apply a `TokenRefreshRequired` hint.
pub(super) async fn handle_token_refresh_required(client: &Arc<SyncClient>, frame: &SyncFrame) {
    let Some(msg) = frame.decode_body::<TokenRefreshRequiredMsg>() else {
        tracing::warn!("TokenRefreshRequired: failed to decode frame body");
        return;
    };
    client.handle_token_refresh_required(&msg).await;
}
