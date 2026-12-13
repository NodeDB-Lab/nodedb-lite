use std::sync::{Arc, Mutex};

use nodedb_types::sync::compensation::CompensationHint;
use nodedb_types::sync::wire::{
    AckStatus, ColumnarInsertAckMsg, FtsIndexAckMsg, KvPushAckMsg, SyncFrame, SyncMessageType,
    TimeseriesAckMsg, VectorInsertAckMsg,
};

use super::super::dispatch_kv::handle_kv_push_ack;
use super::dispatch_acks::{
    handle_columnar_insert_ack, handle_fts_index_ack, handle_timeseries_ack,
    handle_vector_insert_ack,
};
use crate::sync::compensation::CompensationEvent;
use crate::sync::{SyncClient, SyncConfig, SyncDelegate};
use crate::{LiteConfig, NodeDbLite, PagedbStorageMem};

async fn open_test_delegate() -> (Arc<NodeDbLite<PagedbStorageMem>>, Arc<dyn SyncDelegate>) {
    let db = NodeDbLite::open_with_config(
        PagedbStorageMem::open_in_memory().await.unwrap(),
        LiteConfig {
            auto_flush_ms: 0,
            sync_enabled: false,
            ..LiteConfig::default()
        },
    )
    .await
    .unwrap();
    let delegate: Arc<dyn SyncDelegate> = db.clone();
    (db, delegate)
}

async fn dispatch_all_engine_rejections(
    client: &Arc<SyncClient>,
    delegate: &Arc<dyn SyncDelegate>,
    reason: &str,
) {
    let col_frame = SyncFrame::try_encode(
        SyncMessageType::ColumnarInsertAck,
        &ColumnarInsertAckMsg {
            collection: "c".into(),
            batch_id: 1,
            accepted: 0,
            rejected: 1,
            reject_reason: Some(reason.into()),
            applied_seq: 1,
            status: AckStatus::Rejected {
                reason: reason.into(),
            },
        },
    )
    .unwrap();
    handle_columnar_insert_ack(client, delegate, &col_frame).await;

    let vec_frame = SyncFrame::try_encode(
        SyncMessageType::VectorInsertAck,
        &VectorInsertAckMsg {
            collection: "v".into(),
            id: "1".into(),
            batch_id: 2,
            accepted: false,
            reject_reason: Some(reason.into()),
            applied_seq: 1,
            status: AckStatus::Rejected {
                reason: reason.into(),
            },
        },
    )
    .unwrap();
    handle_vector_insert_ack(client, delegate, &vec_frame).await;

    let fts_frame = SyncFrame::try_encode(
        SyncMessageType::FtsIndexAck,
        &FtsIndexAckMsg {
            collection: "f".into(),
            doc_id: "d1".into(),
            batch_id: 3,
            accepted: false,
            reject_reason: Some(reason.into()),
            applied_seq: 1,
            status: AckStatus::Rejected {
                reason: reason.into(),
            },
        },
    )
    .unwrap();
    handle_fts_index_ack(client, delegate, &fts_frame).await;

    let ts_frame = SyncFrame::try_encode(
        SyncMessageType::TimeseriesAck,
        &TimeseriesAckMsg {
            collection: "ts".into(),
            batch_id: 4,
            accepted: 0,
            rejected: 1,
            lsn: 0,
            applied_seq: 1,
            status: AckStatus::Rejected {
                reason: reason.into(),
            },
        },
    )
    .unwrap();
    handle_timeseries_ack(client, delegate, &ts_frame).await;

    let kv_frame = SyncFrame::try_encode(
        SyncMessageType::KvPushAck,
        &KvPushAckMsg {
            collection: "kv".into(),
            key: b"k".to_vec(),
            batch_id: 5,
            accepted: false,
            reject_reason: Some(reason.into()),
            applied_seq: 1,
            status: AckStatus::Rejected {
                reason: reason.into(),
            },
        },
    )
    .unwrap();
    handle_kv_push_ack(client, delegate, &kv_frame).await;
}

#[tokio::test]
async fn non_crdt_ack_handlers_pause_on_auth_rejection() {
    let (db, delegate) = open_test_delegate().await;

    for reason in ["token_expired", "unauthenticated"] {
        let col_client = Arc::new(SyncClient::new(SyncConfig::new("ws://unused", "jwt")));
        let col_frame = SyncFrame::try_encode(
            SyncMessageType::ColumnarInsertAck,
            &ColumnarInsertAckMsg {
                collection: "c".into(),
                batch_id: 1,
                accepted: 0,
                rejected: 1,
                reject_reason: Some(reason.into()),
                applied_seq: 1,
                status: AckStatus::Rejected {
                    reason: reason.into(),
                },
            },
        )
        .unwrap();
        handle_columnar_insert_ack(&col_client, &delegate, &col_frame).await;
        assert!(
            col_client.is_push_paused_for_auth().await,
            "columnar {reason}"
        );

        let vec_client = Arc::new(SyncClient::new(SyncConfig::new("ws://unused", "jwt")));
        let vec_frame = SyncFrame::try_encode(
            SyncMessageType::VectorInsertAck,
            &VectorInsertAckMsg {
                collection: "v".into(),
                id: "1".into(),
                batch_id: 1,
                accepted: false,
                reject_reason: Some(reason.into()),
                applied_seq: 1,
                status: AckStatus::Rejected {
                    reason: reason.into(),
                },
            },
        )
        .unwrap();
        handle_vector_insert_ack(&vec_client, &delegate, &vec_frame).await;
        assert!(
            vec_client.is_push_paused_for_auth().await,
            "vector {reason}"
        );

        let fts_client = Arc::new(SyncClient::new(SyncConfig::new("ws://unused", "jwt")));
        let fts_frame = SyncFrame::try_encode(
            SyncMessageType::FtsIndexAck,
            &FtsIndexAckMsg {
                collection: "f".into(),
                doc_id: "d1".into(),
                batch_id: 1,
                accepted: false,
                reject_reason: Some(reason.into()),
                applied_seq: 1,
                status: AckStatus::Rejected {
                    reason: reason.into(),
                },
            },
        )
        .unwrap();
        handle_fts_index_ack(&fts_client, &delegate, &fts_frame).await;
        assert!(fts_client.is_push_paused_for_auth().await, "fts {reason}");

        let ts_client = Arc::new(SyncClient::new(SyncConfig::new("ws://unused", "jwt")));
        let ts_frame = SyncFrame::try_encode(
            SyncMessageType::TimeseriesAck,
            &TimeseriesAckMsg {
                collection: "ts".into(),
                batch_id: 1,
                accepted: 0,
                rejected: 1,
                lsn: 0,
                applied_seq: 1,
                status: AckStatus::Rejected {
                    reason: reason.into(),
                },
            },
        )
        .unwrap();
        handle_timeseries_ack(&ts_client, &delegate, &ts_frame).await;
        assert!(
            ts_client.is_push_paused_for_auth().await,
            "timeseries {reason}"
        );

        let kv_client = Arc::new(SyncClient::new(SyncConfig::new("ws://unused", "jwt")));
        let kv_frame = SyncFrame::try_encode(
            SyncMessageType::KvPushAck,
            &KvPushAckMsg {
                collection: "kv".into(),
                key: b"k".to_vec(),
                batch_id: 1,
                accepted: false,
                reject_reason: Some(reason.into()),
                applied_seq: 1,
                status: AckStatus::Rejected {
                    reason: reason.into(),
                },
            },
        )
        .unwrap();
        handle_kv_push_ack(&kv_client, &delegate, &kv_frame).await;
        assert!(kv_client.is_push_paused_for_auth().await, "kv {reason}");
    }

    db.shutdown().await;
}

#[tokio::test]
async fn non_crdt_ack_handlers_record_authz_refusal_without_pausing_push() {
    let (db, delegate) = open_test_delegate().await;

    for reason in ["permission_denied", "rls_policy:own_rows"] {
        let provider: crate::sync::client::TokenProvider =
            Arc::new(|| Box::pin(async { Some("fresh".into()) }));
        let client = Arc::new(SyncClient::new(
            SyncConfig::new("ws://unused", "jwt").with_token_provider(provider, 3600),
        ));
        let seen = Arc::new(Mutex::new(Vec::new()));
        let sink = Arc::clone(&seen);
        client.set_compensation_handler(Arc::new(move |event: CompensationEvent| {
            sink.lock().expect("events").push(event);
        }));

        dispatch_all_engine_rejections(&client, &delegate, reason).await;

        assert!(
            !client.is_push_paused_for_auth().await,
            "{reason} must not pause push even when token_provider is configured"
        );
        let events = seen.lock().expect("events");
        assert_eq!(events.len(), 5, "{reason} must record all 5 rejections");
        assert!(
            events
                .iter()
                .all(|e| e.hint == CompensationHint::PermissionDenied),
            "{reason} must map to PermissionDenied compensation"
        );
    }

    db.shutdown().await;
}
