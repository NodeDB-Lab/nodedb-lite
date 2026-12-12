// SPDX-License-Identifier: Apache-2.0

use std::time::Duration;

use nodedb_client::NodeDb;
use nodedb_lite::storage::engine::StorageEngine;
use nodedb_lite::sync::SyncDelegate;
use nodedb_lite::sync::outbound::fts::PendingFtsOperation;
use nodedb_types::Namespace;
use nodedb_types::sync::wire::{
    AckStatus, FtsDeleteAckMsg, FtsDeleteMsg, FtsIndexAckMsg, FtsIndexMsg, SyncMessageType,
};

use crate::common::origin::{ORIGIN_WS, OriginServer, OriginSession};
use crate::common::sql::OriginPgwire;

const WAIT: Duration = Duration::from_secs(10);
const OLD: &str = "oldrocketarticle";
const REPLACEMENT: &str = "newstellararticle";

#[tokio::test]
async fn queued_text_replacement_survives_an_unretired_ack_and_reconnect() {
    let Some(_origin) = OriginServer::try_spawn_with_pgwire() else {
        eprintln!("SKIP: Origin binary unavailable (set NODEDB_BIN or run via `cargo nextest`)");
        return;
    };
    let pg = OriginPgwire::connect().await;
    pg.execute(super::CREATE_ORIGIN).await;
    pg.execute(super::CREATE_ORIGIN_SEARCH_INDEX).await;
    let lite = super::open_lite().await;
    lite.document_put(super::COLLECTION, super::make_doc("target", OLD))
        .await
        .expect("enqueue original text");
    lite.document_delete(super::COLLECTION, "target")
        .await
        .expect("enqueue text deletion");
    lite.document_put(super::COLLECTION, super::make_doc("target", REPLACEMENT))
        .await
        .expect("enqueue replacement text");

    let mut operations = lite
        .pending_fts_operations()
        .await
        .expect("read ordered text queue");
    assert_eq!(operations.len(), 3);
    assert!(
        operations
            .windows(2)
            .all(|pair| pair[0].batch_id() < pair[1].batch_id())
    );
    for operation in &operations {
        assert_eq!(operation.collection(), super::COLLECTION);
        assert_eq!(operation.seq(), 0);
    }
    assert_index(&operations[0], OLD);
    assert!(
        matches!(&operations[1], PendingFtsOperation::Delete { entry, .. } if entry.doc_id == "target")
    );
    assert_index(&operations[2], REPLACEMENT);

    let identity = lite.sync_identity();
    let mut session = OriginSession::connect(ORIGIN_WS, &identity.lite_id, identity.epoch).await;
    let producer_id = session.ack.producer_id;
    let epoch = session.ack.accepted_epoch;
    lite.persist_producer_state(producer_id, epoch).await;
    assert_eq!(lite.load_producer_state().await, (producer_id, epoch));
    assert!(
        lite.stamp_fts_operation(&mut operations[0])
            .await
            .expect("stamp original text")
    );
    assert_eq!(operations[0].seq(), 1);
    send_operation(
        &mut session,
        &operations[0],
        &identity.lite_id,
        producer_id,
        epoch,
        AckStatus::Applied,
        1,
    )
    .await;
    await_text_count(&pg, OLD, 1).await;
    session.close().await;

    let retry = lite
        .pending_fts_operations()
        .await
        .expect("read unretired queue");
    assert_eq!(retry.len(), 3);
    assert_eq!(retry[0].batch_id(), operations[0].batch_id());
    assert_eq!(retry[0].seq(), 1);
    assert_index(&retry[0], OLD);
    let mut resumed = OriginSession::connect(ORIGIN_WS, &identity.lite_id, epoch).await;
    assert_eq!(resumed.ack.producer_id, producer_id);
    assert_eq!(resumed.ack.accepted_epoch, epoch);
    for (offset, operation) in operations.iter_mut().enumerate() {
        assert!(
            lite.stamp_fts_operation(operation)
                .await
                .expect("stamp ordered text")
        );
        let seq = offset as u64 + 1;
        assert_eq!(operation.seq(), seq);
        lite.mark_fts_operation_in_flight(operation)
            .await
            .expect("register text before send");
        let status = if offset == 0 {
            AckStatus::Duplicate
        } else {
            AckStatus::Applied
        };
        send_operation(
            &mut resumed,
            operation,
            &identity.lite_id,
            producer_id,
            epoch,
            status,
            seq,
        )
        .await;
        lite.acknowledge_fts_operation(
            operation.namespace(),
            operation.batch_id(),
            operation.collection(),
            seq,
        )
        .await
        .expect("retire exact acknowledged text");
        if offset == 1 {
            await_text_count(&pg, OLD, 0).await;
        }
    }
    await_text_count(&pg, REPLACEMENT, 1).await;
    await_text_count(&pg, OLD, 0).await;
    for namespace in [Namespace::FtsIndexPending, Namespace::FtsDeletePending] {
        assert_eq!(
            lite.storage()
                .count(namespace)
                .await
                .expect("count remaining text"),
            0
        );
    }
    assert!(
        lite.pending_fts_operations()
            .await
            .expect("read retired queue")
            .is_empty()
    );
    resumed.close().await;
    lite.shutdown().await;
}

#[tokio::test]
async fn absent_delete_and_empty_index_consume_sequences_across_reconnect() {
    let Some(_origin) = OriginServer::try_spawn_with_pgwire() else {
        eprintln!("SKIP: Origin binary unavailable (set NODEDB_BIN or run via `cargo nextest`)");
        return;
    };
    let pg = OriginPgwire::connect().await;
    pg.execute(super::CREATE_ORIGIN).await;
    pg.execute(super::CREATE_ORIGIN_SEARCH_INDEX).await;
    let lite_id = "fts-empty-and-absent";
    let mut session = OriginSession::connect(ORIGIN_WS, lite_id, 1).await;
    let producer_id = session.ack.producer_id;
    let epoch = session.ack.accepted_epoch;
    assert_ne!(producer_id, 0);
    let operations = [
        PendingFtsOperation::Delete {
            key: Vec::new(),
            entry: nodedb_lite::sync::outbound::fts::PendingFtsDelete {
                batch_id: 1,
                collection: super::COLLECTION.into(),
                doc_id: "absent".into(),
                seq: 1,
            },
        },
        PendingFtsOperation::Index {
            key: Vec::new(),
            entry: nodedb_lite::sync::outbound::fts::PendingFtsIndex {
                batch_id: 2,
                collection: super::COLLECTION.into(),
                doc_id: "target".into(),
                fields: Vec::new(),
                seq: 2,
            },
        },
        PendingFtsOperation::Index {
            key: Vec::new(),
            entry: nodedb_lite::sync::outbound::fts::PendingFtsIndex {
                batch_id: 3,
                collection: super::COLLECTION.into(),
                doc_id: "target".into(),
                fields: vec![("body".into(), REPLACEMENT.into())],
                seq: 3,
            },
        },
    ];
    for operation in &operations {
        send_operation(
            &mut session,
            operation,
            lite_id,
            producer_id,
            epoch,
            AckStatus::Applied,
            operation.seq(),
        )
        .await;
    }
    session.close().await;
    let mut resumed = OriginSession::connect(ORIGIN_WS, lite_id, epoch).await;
    assert_eq!(resumed.ack.producer_id, producer_id);
    assert_eq!(resumed.ack.accepted_epoch, epoch);
    for operation in &operations[..2] {
        send_operation(
            &mut resumed,
            operation,
            lite_id,
            producer_id,
            epoch,
            AckStatus::Duplicate,
            3,
        )
        .await;
    }
    resumed.close().await;
}

fn assert_index(operation: &PendingFtsOperation, text: &str) {
    let PendingFtsOperation::Index { entry, .. } = operation else {
        panic!("expected an index operation");
    };
    assert_eq!(entry.doc_id, "target");
    assert_eq!(entry.fields, vec![("body".to_owned(), text.to_owned())]);
}

async fn send_operation(
    session: &mut OriginSession,
    operation: &PendingFtsOperation,
    lite_id: &str,
    producer_id: u64,
    epoch: u64,
    expected_status: AckStatus,
    frontier: u64,
) {
    let (doc_id, batch_id, collection, accepted, reject_reason, status, applied_seq) =
        match operation {
            PendingFtsOperation::Index { entry, .. } => {
                let message = FtsIndexMsg {
                    lite_id: lite_id.into(),
                    collection: entry.collection.clone(),
                    doc_id: entry.doc_id.clone(),
                    fields: entry.fields.clone(),
                    batch_id: entry.batch_id,
                    producer_id,
                    epoch,
                    seq: entry.seq,
                };
                session.send(SyncMessageType::FtsIndex, &message).await;
                let ack: FtsIndexAckMsg = session.next_of(SyncMessageType::FtsIndexAck).await;
                (
                    ack.doc_id,
                    ack.batch_id,
                    ack.collection,
                    ack.accepted,
                    ack.reject_reason,
                    ack.status,
                    ack.applied_seq,
                )
            }
            PendingFtsOperation::Delete { entry, .. } => {
                let message = FtsDeleteMsg {
                    lite_id: lite_id.into(),
                    collection: entry.collection.clone(),
                    doc_id: entry.doc_id.clone(),
                    batch_id: entry.batch_id,
                    producer_id,
                    epoch,
                    seq: entry.seq,
                };
                session.send(SyncMessageType::FtsDelete, &message).await;
                let ack: FtsDeleteAckMsg = session.next_of(SyncMessageType::FtsDeleteAck).await;
                (
                    ack.doc_id,
                    ack.batch_id,
                    ack.collection,
                    ack.accepted,
                    ack.reject_reason,
                    ack.status,
                    ack.applied_seq,
                )
            }
        };
    let expected_doc = match operation {
        PendingFtsOperation::Index { entry, .. } => &entry.doc_id,
        PendingFtsOperation::Delete { entry, .. } => &entry.doc_id,
    };
    assert_eq!(&doc_id, expected_doc);
    assert_eq!(batch_id, operation.batch_id());
    assert_eq!(collection, operation.collection());
    assert!(accepted, "Origin refused text operation: {reject_reason:?}");
    assert_eq!(reject_reason, None);
    assert_eq!(status, expected_status);
    assert_eq!(applied_seq, frontier);
}

async fn await_text_count(pg: &OriginPgwire, token: &str, expected: usize) {
    let sql = format!(
        "SELECT id FROM {} WHERE text_match(body, '{token}') LIMIT 10",
        super::COLLECTION
    );
    tokio::time::timeout(WAIT, async {
        loop {
            if pg.query(&sql).await.len() == expected {
                return;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .unwrap_or_else(|_| {
        panic!("Origin text query {token:?} did not return exactly {expected} rows")
    });
}
