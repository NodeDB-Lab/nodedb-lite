//! `CollectionSchema`, `CollectionSchemaReject`, stale-incarnation delta
//! rejects, and `TokenRefreshRequired`.
//!
//! Origin answers every client announce with a `CollectionSchema` frame
//! carrying the collection's incarnation, or with a `CollectionSchemaReject`.
//! An answer whose body does not decode names no collection. Every announce
//! that awaits an answer then goes out again after its retry backoff.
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

use super::inbound_body::decode_body;
use crate::sync::client::{IncarnationChange, SyncClient};
use crate::sync::delegate::SyncDelegate;

/// What Lite does with an announce answer whose body does not decode.
const UNDECODABLE_ANSWER: &str = "every unanswered collection announce goes out again after \
                                  its backoff";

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
    let Ok(msg) = decode_body::<CollectionSchemaSyncMsg>(client, frame, UNDECODABLE_ANSWER).await
    else {
        retry_unanswered_announces(client).await;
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
    let Ok(reject) =
        decode_body::<CollectionSchemaRejectMsg>(client, frame, UNDECODABLE_ANSWER).await
    else {
        retry_unanswered_announces(client).await;
        return;
    };
    client.record_schema_reject(&reject).await;
}

/// Apply an announce answer whose body did not decode: every announce that
/// awaits an answer goes out again after its retry backoff.
async fn retry_unanswered_announces(client: &SyncClient) {
    let collections = client
        .record_undecodable_announce_answer(crate::runtime::now_millis())
        .await;
    tracing::warn!(
        collections = ?collections,
        "collection announce answer did not decode; announcing again after backoff"
    );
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
    // An undecodable hint is dropped. A token provider still refreshes: at
    // its lifetime threshold, or on a `PermissionDenied` delta refusal.
    let Ok(msg) =
        decode_body::<TokenRefreshRequiredMsg>(client, frame, "token refresh hint ignored").await
    else {
        return;
    };
    client.handle_token_refresh_required(&msg).await;
}

#[cfg(test)]
mod tests {
    use nodedb_types::sync::wire::SyncMessageType;

    use super::*;
    use crate::sync::SyncConfig;
    use crate::{LiteConfig, NodeDbLite, PagedbStorageMem};

    /// An undecodable `CollectionSchema` or `CollectionSchemaReject` answer
    /// sends every unanswered announce again after its backoff. An answered
    /// or permanently refused collection is unchanged.
    #[tokio::test]
    async fn an_undecodable_announce_answer_reaches_the_announce_retry() {
        let storage = PagedbStorageMem::open_in_memory().await.unwrap();
        let db = NodeDbLite::open_with_config(
            storage,
            LiteConfig {
                auto_flush_ms: 0,
                sync_enabled: true,
                ..LiteConfig::default()
            },
        )
        .await
        .unwrap();
        let delegate: Arc<dyn SyncDelegate> = db.clone();
        let client = Arc::new(SyncClient::new(SyncConfig::new("ws://unused", "unused")));

        for msg_type in [
            SyncMessageType::CollectionSchema,
            SyncMessageType::CollectionSchemaReject,
        ] {
            {
                let mut announces = client.announces().lock().await;
                announces.reset();
                for name in ["answered", "pending", "refused"] {
                    announces.mark_sent(name, 1);
                }
                announces.record_answer("answered");
                announces.record_permanent("refused");
            }
            // 0xc1 is the one MessagePack marker no encoder writes.
            let frame = {
                let mut frame =
                    SyncFrame::new_msgpack(msg_type, &()).expect("an empty body encodes");
                frame.body = vec![0xc1];
                frame
            };
            crate::sync::transport::dispatch::dispatch_frame(&client, &delegate, &frame).await;

            let now = crate::runtime::now_millis();
            let announces = client.announces().lock().await;
            assert!(announces.awaiting_names().is_empty(), "{msg_type:?}");
            assert!(!announces.is_due("pending", now), "{msg_type:?}");
            assert!(announces.is_due("pending", now + 60_000), "{msg_type:?}");
            assert!(announces.is_answered("answered"), "{msg_type:?}");
            assert!(!announces.is_due("refused", u64::MAX), "{msg_type:?}");
        }
        db.shutdown().await;
    }
}
