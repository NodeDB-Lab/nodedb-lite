// SPDX-License-Identifier: Apache-2.0

use std::time::Duration;

use nodedb_types::geometry::{Geometry, Srid, SridGeometry};
use nodedb_types::sync::wire::{
    AckStatus, SpatialDeleteAckMsg, SpatialDeleteMsg, SpatialInsertAckMsg, SpatialInsertMsg,
    SyncMessageType,
};

use crate::common::origin::{ORIGIN_WS, OriginServer, OriginSession};
use crate::common::sql::OriginPgwire;

const WAIT: Duration = Duration::from_secs(10);

#[tokio::test]
async fn spatial_refusals_preserve_geometry_and_consumed_frontiers_across_reconnect() {
    let Some(_origin) = OriginServer::try_spawn_with_pgwire() else {
        eprintln!("SKIP: Origin binary unavailable (set NODEDB_BIN or run via `cargo nextest`)");
        return;
    };
    let pg = OriginPgwire::connect().await;
    pg.execute(super::CREATE_ORIGIN).await;
    let lite_id = "spatial-consuming-outcomes";
    let mut session = OriginSession::connect(ORIGIN_WS, lite_id, 1).await;
    let producer_id = session.ack.producer_id;
    let epoch = session.ack.accepted_epoch;
    assert_ne!(producer_id, 0);
    let unknown = SpatialInsertMsg {
        lite_id: lite_id.into(),
        collection: super::COLLECTION.into(),
        field: super::FIELD.into(),
        doc_id: "opaque-target".into(),
        geometry_bytes: geometry_bytes(999, -0.13, 51.51),
        batch_id: 101,
        producer_id,
        epoch,
        seq: 1,
    };
    let refused = send_insert(&mut session, &unknown).await;
    assert_rejected(&refused, 1, "SRID 999 is not defined");
    await_count(&pg, -0.13, 51.51, 0).await;

    let original = SpatialInsertMsg {
        geometry_bytes: geometry_bytes(4326, -0.13, 51.51),
        batch_id: 102,
        seq: 2,
        ..unknown.clone()
    };
    let applied = send_insert(&mut session, &original).await;
    assert_insert_success(&applied, AckStatus::Applied, 2);
    await_count(&pg, -0.13, 51.51, 1).await;

    let mixed = SpatialInsertMsg {
        geometry_bytes: geometry_bytes(3857, 500_000.0, 600_000.0),
        batch_id: 103,
        seq: 3,
        ..unknown.clone()
    };
    let refused = send_insert(&mut session, &mixed).await;
    assert_rejected(&refused, 3, "3857");
    assert!(
        refused
            .reject_reason
            .as_deref()
            .expect("mixed SRID reason")
            .contains("4326")
    );
    await_count(&pg, -0.13, 51.51, 1).await;

    let replacement = SpatialInsertMsg {
        geometry_bytes: geometry_bytes(4326, -0.20, 51.55),
        batch_id: 104,
        seq: 4,
        ..unknown.clone()
    };
    let applied = send_insert(&mut session, &replacement).await;
    assert_insert_success(&applied, AckStatus::Applied, 4);
    await_count(&pg, -0.13, 51.51, 0).await;
    await_count(&pg, -0.20, 51.55, 1).await;

    let absent = SpatialDeleteMsg {
        lite_id: lite_id.into(),
        collection: super::COLLECTION.into(),
        field: super::FIELD.into(),
        doc_id: "never-bound".into(),
        batch_id: 105,
        producer_id,
        epoch,
        seq: 5,
    };
    let applied = send_delete(&mut session, &absent).await;
    assert_delete_success(&applied, AckStatus::Applied, 5);
    await_count(&pg, -0.20, 51.55, 1).await;
    session.close().await;

    let mut resumed = OriginSession::connect(ORIGIN_WS, lite_id, epoch).await;
    assert_eq!(resumed.ack.producer_id, producer_id);
    assert_eq!(resumed.ack.accepted_epoch, epoch);
    let duplicate = send_insert(&mut resumed, &replacement).await;
    assert_insert_success(&duplicate, AckStatus::Duplicate, 5);
    let consumed = send_insert(&mut resumed, &unknown).await;
    assert_insert_success(&consumed, AckStatus::Duplicate, 5);
    await_count(&pg, -0.20, 51.55, 1).await;

    let remove = SpatialDeleteMsg {
        doc_id: unknown.doc_id,
        batch_id: 106,
        seq: 6,
        ..absent
    };
    let applied = send_delete(&mut resumed, &remove).await;
    assert_delete_success(&applied, AckStatus::Applied, 6);
    await_count(&pg, -0.20, 51.55, 0).await;
    resumed.close().await;
}

fn geometry_bytes(srid: u32, lng: f64, lat: f64) -> Vec<u8> {
    let geometry = SridGeometry::new(
        Srid::new(srid).expect("test SRID is in range"),
        Geometry::point(lng, lat),
    );
    zerompk::to_msgpack_vec(&geometry).expect("encode typed spatial geometry")
}

async fn send_insert(
    session: &mut OriginSession,
    message: &SpatialInsertMsg,
) -> SpatialInsertAckMsg {
    session.send(SyncMessageType::SpatialInsert, message).await;
    let ack: SpatialInsertAckMsg = session.next_of(SyncMessageType::SpatialInsertAck).await;
    assert_eq!(ack.batch_id, message.batch_id);
    assert_eq!(ack.collection, message.collection);
    assert_eq!(ack.field, message.field);
    assert_eq!(ack.doc_id, message.doc_id);
    ack
}

async fn send_delete(
    session: &mut OriginSession,
    message: &SpatialDeleteMsg,
) -> SpatialDeleteAckMsg {
    session.send(SyncMessageType::SpatialDelete, message).await;
    let ack: SpatialDeleteAckMsg = session.next_of(SyncMessageType::SpatialDeleteAck).await;
    assert_eq!(ack.batch_id, message.batch_id);
    assert_eq!(ack.collection, message.collection);
    assert_eq!(ack.field, message.field);
    assert_eq!(ack.doc_id, message.doc_id);
    ack
}

fn assert_rejected(ack: &SpatialInsertAckMsg, frontier: u64, detail: &str) {
    let AckStatus::Rejected { reason } = &ack.status else {
        panic!("expected consuming spatial refusal, got {ack:?}");
    };
    assert!(!ack.accepted);
    assert!(reason.contains(detail), "unexpected refusal: {reason}");
    assert_eq!(ack.reject_reason.as_deref(), Some(reason.as_str()));
    assert_eq!(ack.applied_seq, frontier);
}

fn assert_insert_success(ack: &SpatialInsertAckMsg, status: AckStatus, frontier: u64) {
    assert!(ack.accepted, "Origin refused geometry: {ack:?}");
    assert_eq!(ack.reject_reason, None);
    assert_eq!(ack.status, status);
    assert_eq!(ack.applied_seq, frontier);
}

fn assert_delete_success(ack: &SpatialDeleteAckMsg, status: AckStatus, frontier: u64) {
    assert!(ack.accepted, "Origin refused geometry deletion: {ack:?}");
    assert_eq!(ack.reject_reason, None);
    assert_eq!(ack.status, status);
    assert_eq!(ack.applied_seq, frontier);
}

async fn await_count(pg: &OriginPgwire, lng: f64, lat: f64, expected: usize) {
    tokio::time::timeout(WAIT, async {
        loop {
            if super::query_dwithin(pg, lng, lat, 100.0).await == expected {
                return;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .unwrap_or_else(|_| {
        panic!("Origin spatial query at ({lng}, {lat}) did not return exactly {expected} rows")
    });
}
