use std::sync::Arc;

use nodedb_types::sync::wire::{
    AckStatus, ColumnarInsertAckMsg, FtsIndexAckMsg, KvPushAckMsg, SyncFrame, SyncMessageType,
    TimeseriesAckMsg, VectorInsertAckMsg,
};

use super::super::dispatch_kv::handle_kv_push_ack;
use super::dispatch_acks::{
    handle_columnar_insert_ack, handle_fts_index_ack, handle_timeseries_ack,
    handle_vector_insert_ack,
};
use crate::sync::{SyncClient, SyncConfig, SyncDelegate};
use crate::{LiteConfig, NodeDbLite, PagedbStorageMem};

#[tokio::test]
async fn non_crdt_ack_handlers_pause_on_auth_rejection() {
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

    let col_client = Arc::new(SyncClient::new(SyncConfig::new("ws://unused", "jwt")));
    let col_frame = SyncFrame::try_encode(
        SyncMessageType::ColumnarInsertAck,
        &ColumnarInsertAckMsg {
            collection: "c".into(),
            batch_id: 1,
            accepted: 0,
            rejected: 1,
            reject_reason: Some("token_expired".into()),
            applied_seq: 1,
            status: AckStatus::Rejected {
                reason: "token_expired".into(),
            },
        },
    )
    .unwrap();
    handle_columnar_insert_ack(&col_client, &delegate, &col_frame).await;
    assert!(col_client.is_push_paused_for_auth().await);

    let vec_client = Arc::new(SyncClient::new(SyncConfig::new("ws://unused", "jwt")));
    let vec_frame = SyncFrame::try_encode(
        SyncMessageType::VectorInsertAck,
        &VectorInsertAckMsg {
            collection: "v".into(),
            id: "1".into(),
            batch_id: 1,
            accepted: false,
            reject_reason: Some("token_expired".into()),
            applied_seq: 1,
            status: AckStatus::Rejected {
                reason: "token_expired".into(),
            },
        },
    )
    .unwrap();
    handle_vector_insert_ack(&vec_client, &delegate, &vec_frame).await;
    assert!(vec_client.is_push_paused_for_auth().await);

    let fts_client = Arc::new(SyncClient::new(SyncConfig::new("ws://unused", "jwt")));
    let fts_frame = SyncFrame::try_encode(
        SyncMessageType::FtsIndexAck,
        &FtsIndexAckMsg {
            collection: "f".into(),
            doc_id: "d1".into(),
            batch_id: 1,
            accepted: false,
            reject_reason: Some("token_expired".into()),
            applied_seq: 1,
            status: AckStatus::Rejected {
                reason: "token_expired".into(),
            },
        },
    )
    .unwrap();
    handle_fts_index_ack(&fts_client, &delegate, &fts_frame).await;
    assert!(fts_client.is_push_paused_for_auth().await);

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
                reason: "token_expired".into(),
            },
        },
    )
    .unwrap();
    handle_timeseries_ack(&ts_client, &delegate, &ts_frame).await;
    assert!(ts_client.is_push_paused_for_auth().await);

    let kv_client = Arc::new(SyncClient::new(SyncConfig::new("ws://unused", "jwt")));
    let kv_frame = SyncFrame::try_encode(
        SyncMessageType::KvPushAck,
        &KvPushAckMsg {
            collection: "kv".into(),
            key: b"k".to_vec(),
            batch_id: 1,
            accepted: false,
            reject_reason: Some("token_expired".into()),
            applied_seq: 1,
            status: AckStatus::Rejected {
                reason: "token_expired".into(),
            },
        },
    )
    .unwrap();
    handle_kv_push_ack(&kv_client, &delegate, &kv_frame).await;
    assert!(kv_client.is_push_paused_for_auth().await);

    db.shutdown().await;
}
