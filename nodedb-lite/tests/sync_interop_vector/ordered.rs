// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;
use std::time::Duration;

use nodedb_client::NodeDb;
use nodedb_lite::storage::engine::StorageEngine;
use nodedb_lite::sync::outbound::vector::PendingVectorOperation;
use nodedb_lite::sync::{SyncClient, SyncConfig, SyncDelegate, run_sync_loop};
use nodedb_lite::{NodeDbLite, PagedbStorageMem};
use nodedb_types::Namespace;
use nodedb_types::sync::wire::{AckStatus, SyncMessageType, VectorInsertAckMsg, VectorInsertMsg};
use tokio_postgres::{Row, types::Type};

use crate::common::origin::{ORIGIN_WS, OriginServer, OriginSession};
use crate::common::sql::OriginPgwire;

const WAIT: Duration = Duration::from_secs(10);

#[tokio::test]
async fn consumed_vector_refusal_allows_next_sequence_and_stays_consumed_after_reconnect() {
    let Some(_origin) = OriginServer::try_spawn_with_pgwire() else {
        eprintln!("SKIP: Origin binary unavailable (set NODEDB_BIN or run via `cargo nextest`)");
        return;
    };
    let pg = OriginPgwire::connect().await;
    pg.execute(super::CREATE_ORIGIN).await;

    let lite_id = "vector-consumed-refusal";
    let mut session = OriginSession::connect(ORIGIN_WS, lite_id, 1).await;
    let producer_id = session.ack.producer_id;
    let epoch = session.ack.accepted_epoch;
    assert_ne!(producer_id, 0);
    let invalid = VectorInsertMsg {
        lite_id: lite_id.into(),
        collection: "vec_sync_test".into(),
        id: "target".into(),
        vector: vec![1.0],
        dim: 3,
        field_name: String::new(),
        batch_id: 1,
        producer_id,
        epoch,
        seq: 1,
    };
    session.send(SyncMessageType::VectorInsert, &invalid).await;
    let rejected: VectorInsertAckMsg = session.next_of(SyncMessageType::VectorInsertAck).await;
    assert!(matches!(rejected.status, AckStatus::Rejected { .. }));
    assert!(!rejected.accepted);
    assert_eq!(rejected.applied_seq, 1);
    assert_eq!(rejected.batch_id, invalid.batch_id);

    let valid = VectorInsertMsg {
        vector: vec![0.0, 1.0, 0.0],
        batch_id: 2,
        seq: 2,
        ..invalid.clone()
    };
    session.send(SyncMessageType::VectorInsert, &valid).await;
    let applied: VectorInsertAckMsg = session.next_of(SyncMessageType::VectorInsertAck).await;
    assert_eq!(applied.status, AckStatus::Applied);
    assert!(applied.accepted);
    assert_eq!(applied.applied_seq, 2);
    session.close().await;

    let mut resumed = OriginSession::connect(ORIGIN_WS, lite_id, epoch).await;
    assert_eq!(resumed.ack.producer_id, producer_id);
    assert_eq!(resumed.ack.accepted_epoch, epoch);
    resumed.send(SyncMessageType::VectorInsert, &invalid).await;
    let replay: VectorInsertAckMsg = resumed.next_of(SyncMessageType::VectorInsertAck).await;
    assert_eq!(replay.status, AckStatus::Duplicate);
    assert_eq!(replay.applied_seq, 2);
    assert_eq!(replay.batch_id, invalid.batch_id);
    await_replacement_vector(&pg).await;
    resumed.close().await;
}

#[tokio::test]
async fn queued_vector_replacement_survives_an_unretired_ack_and_reconnect() {
    let Some(_origin) = OriginServer::try_spawn_with_pgwire() else {
        eprintln!("SKIP: Origin binary unavailable (set NODEDB_BIN or run via `cargo nextest`)");
        return;
    };
    let pg = OriginPgwire::connect().await;
    pg.execute(super::CREATE_ORIGIN).await;
    let lite = super::open_lite().await;
    lite.vector_insert("vec_sync_test", "target", &[1.0, 0.0, 0.0], None)
        .await
        .expect("enqueue original vector");
    lite.vector_delete("vec_sync_test", "target")
        .await
        .expect("enqueue vector deletion");
    lite.vector_insert("vec_sync_test", "target", &[0.0, 1.0, 0.0], None)
        .await
        .expect("enqueue replacement vector");

    let identity = SyncDelegate::sync_identity(lite.as_ref());
    let mut pending = lite
        .pending_vector_operations()
        .await
        .expect("read ordered queue");
    assert_eq!(pending.len(), 3);
    assert!(matches!(pending[0], PendingVectorOperation::Insert { .. }));
    assert!(matches!(pending[1], PendingVectorOperation::Delete { .. }));
    assert!(matches!(pending[2], PendingVectorOperation::Insert { .. }));
    let first = &mut pending[0];
    assert!(
        lite.stamp_vector_operation(first)
            .await
            .expect("stamp first insert")
    );
    assert_eq!(first.seq(), 1);
    let PendingVectorOperation::Insert { entry, .. } = first else {
        unreachable!("the ordered head is an insert");
    };

    let mut session = OriginSession::connect(ORIGIN_WS, &identity.lite_id, identity.epoch).await;
    let producer_id = session.ack.producer_id;
    let accepted_epoch = session.ack.accepted_epoch;
    lite.persist_producer_state(producer_id, accepted_epoch)
        .await;
    assert_eq!(
        lite.load_producer_state().await,
        (producer_id, accepted_epoch)
    );
    let sent = VectorInsertMsg {
        lite_id: identity.lite_id,
        collection: entry.collection.clone(),
        id: entry.id.clone(),
        vector: entry.vector.clone(),
        dim: entry.dim,
        field_name: entry.field_name.clone(),
        batch_id: entry.batch_id,
        producer_id,
        epoch: accepted_epoch,
        seq: entry.seq,
    };
    session.send(SyncMessageType::VectorInsert, &sent).await;
    let ack: VectorInsertAckMsg = session.next_of(SyncMessageType::VectorInsertAck).await;
    assert_eq!(ack.status, AckStatus::Applied);
    assert_eq!(ack.applied_seq, 1);
    session.close().await;

    // The server consumed the first insert, but Lite never processed its ACK.
    assert_eq!(pending_count(&lite).await, 3);
    let retry = lite
        .pending_vector_operations()
        .await
        .expect("read retry queue");
    assert_eq!(retry[0].seq(), sent.seq);
    let runner = RunningSync::start(Arc::clone(&lite));
    tokio::time::timeout(WAIT, async {
        while pending_count(&lite).await != 0 {
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("all ordered vector entries receive terminal ACKs after reconnect");
    await_replacement_vector(&pg).await;
    runner.stop().await;
    lite.shutdown().await;
}

async fn pending_count(lite: &NodeDbLite<PagedbStorageMem>) -> u64 {
    let storage = lite.storage();
    storage
        .count(Namespace::VectorInsertPending)
        .await
        .expect("count pending vector inserts")
        + storage
            .count(Namespace::VectorDeletePending)
            .await
            .expect("count pending vector deletes")
}

async fn await_replacement_vector(pg: &OriginPgwire) {
    tokio::time::timeout(WAIT, async {
        loop {
            let rows = pg
                .poll_query(
                    "SELECT id, vector_distance(embedding, ARRAY[0.0, 1.0, 0.0]) AS distance \
                     FROM vec_sync_test \
                     ORDER BY vector_distance(embedding, ARRAY[0.0, 1.0, 0.0]) LIMIT 2",
                )
                .await;
            if rows.len() == 1 {
                let distance = vector_distance(&rows[0]);
                assert!(distance.is_finite(), "Origin returned non-finite distance");
                if distance.abs() < 1e-6 {
                    return;
                }
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("Origin retains exactly the replacement vector at zero distance");
}

fn vector_distance(row: &Row) -> f64 {
    let column = row
        .columns()
        .iter()
        .find(|column| column.name() == "distance")
        .expect("Origin projection contains the distance alias");
    match column.type_() {
        &Type::FLOAT8 => row.try_get("distance").expect("decode FLOAT8 distance"),
        &Type::FLOAT4 => f64::from(
            row.try_get::<_, f32>("distance")
                .expect("decode FLOAT4 distance"),
        ),
        &Type::TEXT => row
            .try_get::<_, &str>("distance")
            .expect("decode TEXT distance")
            .parse()
            .expect("Origin TEXT distance contains a number"),
        other => panic!("Origin distance has unexpected PostgreSQL type {other}"),
    }
}

struct RunningSync(Option<tokio::task::JoinHandle<()>>);

impl RunningSync {
    fn start(lite: Arc<NodeDbLite<PagedbStorageMem>>) -> Self {
        let client = Arc::new(SyncClient::new(
            SyncConfig::new(ORIGIN_WS, "").with_trust_mode(true),
        ));
        let delegate: Arc<dyn SyncDelegate> = lite;
        Self(Some(tokio::spawn(run_sync_loop(client, delegate))))
    }

    async fn stop(mut self) {
        if let Some(task) = self.0.take() {
            task.abort();
            assert!(task.await.is_err_and(|error| error.is_cancelled()));
        }
    }
}

impl Drop for RunningSync {
    fn drop(&mut self) {
        if let Some(task) = &self.0 {
            task.abort();
        }
    }
}
