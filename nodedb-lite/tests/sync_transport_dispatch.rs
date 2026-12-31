// SPDX-License-Identifier: Apache-2.0

//! Transport routing, end to end over a real WebSocket.
//!
//! Each test stands up a mock Origin on loopback, runs the public
//! `run_sync_loop` against it, and asserts that a frame put on the wire
//! reaches the right `SyncDelegate` callback — or, for the outbound
//! direction, that the client puts the right frames on the wire in the right
//! order. Nothing here reaches into the transport's private dispatch
//! functions, so the handshake, receive loop, and push loop are all exercised
//! as a client actually uses them.

#![cfg(feature = "sync")]

use std::sync::Arc;
use std::time::Duration;

use nodedb_lite::engine::crdt::engine::PendingDelta;
use nodedb_lite::nodedb::CollectionMeta;
use nodedb_lite::sync::{SyncClient, SyncConfig, SyncDelegate, run_sync_loop};
use nodedb_types::sync::wire::SyncMessageType;

pub mod common;

use common::mock_delegate::MockDelegate;
use common::ws_origin::{MockOrigin, await_until, collect_frames_for, next_data_frame, send_frame};

/// Window for observing outbound traffic. The push loop ticks every 100ms, so
/// this covers several ticks — enough for a missing per-session dedup to show
/// up as a repeated announce.
const PUSH_OBSERVATION_WINDOW: Duration = Duration::from_millis(600);

/// Aborts the sync loop when the test ends, so a client that is mid-reconnect
/// does not outlive its mock Origin.
struct LoopGuard(tokio::task::JoinHandle<()>);

impl Drop for LoopGuard {
    fn drop(&mut self) {
        self.0.abort();
    }
}

fn make_client(origin: &MockOrigin) -> Arc<SyncClient> {
    Arc::new(SyncClient::new(SyncConfig::new(
        origin.url(),
        "test.jwt.token",
    )))
}

fn spawn_loop(client: &Arc<SyncClient>, mock: &Arc<MockDelegate>) -> LoopGuard {
    let delegate: Arc<dyn SyncDelegate> = Arc::clone(mock) as _;
    LoopGuard(tokio::spawn(run_sync_loop(Arc::clone(client), delegate)))
}

fn delta_ack(
    mutation_id: u64,
    status: nodedb_types::sync::wire::AckStatus,
) -> nodedb_types::sync::wire::DeltaAckMsg {
    nodedb_types::sync::wire::DeltaAckMsg {
        mutation_id,
        lsn: 100,
        clock_skew_warning_ms: None,
        applied_seq: 0,
        status,
    }
}

fn delta_reject(mutation_id: u64) -> nodedb_types::sync::wire::DeltaRejectMsg {
    nodedb_types::sync::wire::DeltaRejectMsg {
        mutation_id,
        reason: "unique violation".into(),
        compensation: None,
    }
}

#[tokio::test]
async fn dispatch_delta_ack() {
    let origin = MockOrigin::bind().await;
    let client = make_client(&origin);
    let mock = Arc::new(MockDelegate::new());
    let _guard = spawn_loop(&client, &mock);

    let mut ws = origin.accept_handshaked().await;
    send_frame(
        &mut ws,
        SyncMessageType::DeltaAck,
        &delta_ack(42, nodedb_types::sync::wire::AckStatus::Applied),
    )
    .await;

    let recorded = mock.as_ref();
    await_until(
        move || async move { recorded.acked_up_to() == 42 },
        "an Applied DeltaAck to retire mutation 42",
    )
    .await;
}

#[tokio::test]
async fn dispatch_delta_reject() {
    let origin = MockOrigin::bind().await;
    let client = make_client(&origin);
    let mock = Arc::new(MockDelegate::new());
    let _guard = spawn_loop(&client, &mock);

    let mut ws = origin.accept_handshaked().await;
    send_frame(&mut ws, SyncMessageType::DeltaReject, &delta_reject(7)).await;

    let recorded = mock.as_ref();
    await_until(
        move || async move { recorded.rejected() == vec![7] },
        "a DeltaReject to reach the delegate",
    )
    .await;
}

/// Origin refuses a delta whose Loro peer id belongs to another replica. The
/// client is the only layer that can recover: every later write carries the
/// same refused id, so a client that merely reports the refusal never syncs
/// again. The refusal must reach the rotation path, not the rollback path.
#[tokio::test]
async fn peer_id_collision_reject_drives_a_rotation() {
    let origin = MockOrigin::bind().await;
    let client = make_client(&origin);
    let mock = Arc::new(MockDelegate::new());
    let before = mock.peer_id();
    let _guard = spawn_loop(&client, &mock);

    let mut ws = origin.accept_handshaked().await;
    send_frame(
        &mut ws,
        SyncMessageType::DeltaReject,
        &nodedb_types::sync::wire::DeltaRejectMsg {
            mutation_id: 7,
            reason: "PEER_ID_COLLISION: peer id 7 on collection 'users' is already owned by \
                     another replica"
                .into(),
            compensation: Some(nodedb_types::sync::compensation::CompensationHint::Custom {
                constraint: nodedb_types::sync::compensation::CompensationHint::PEER_ID_COLLISION
                    .into(),
                detail: "peer id owned by another replica".into(),
            }),
        },
    )
    .await;

    let recorded = mock.as_ref();
    await_until(
        move || async move { recorded.peer_id_rotations() == 1 },
        "a peer-id collision refusal to drive a rotation",
    )
    .await;

    assert_ne!(mock.peer_id(), before, "the rotation must change the id");
    assert!(
        mock.rejected().is_empty(),
        "a collision must not be rolled back as a constraint violation — that deletes the \
         row and drops the write"
    );
}

/// A `Gap` ack means Origin did NOT apply the delta — it expected a different
/// sequence number and skipped this frame entirely. Acknowledging it discards
/// the pending delta, so the write is lost with only a warning logged.
///
/// A non-applied ack must not retire the delta from the pending queue.
#[tokio::test]
async fn gap_ack_does_not_retire_the_unapplied_delta() {
    let origin = MockOrigin::bind().await;
    let client = make_client(&origin);
    let mock = Arc::new(MockDelegate::new());
    let _guard = spawn_loop(&client, &mock);

    let mut ws = origin.accept_handshaked().await;
    send_frame(
        &mut ws,
        SyncMessageType::DeltaAck,
        &delta_ack(
            42,
            nodedb_types::sync::wire::AckStatus::Gap { expected: 41 },
        ),
    )
    .await;
    // Frames are dispatched in arrival order, so once this later frame's
    // effect is visible the Gap ack has certainly been handled — the absence
    // of an acknowledge is then a real absence, not a race.
    send_frame(&mut ws, SyncMessageType::DeltaReject, &delta_reject(99)).await;

    let recorded = mock.as_ref();
    await_until(
        move || async move { recorded.rejected() == vec![99] },
        "the frame following the Gap ack to be dispatched",
    )
    .await;

    assert_eq!(
        mock.acked_up_to(),
        0,
        "a Gap ack retired a delta Origin never applied; the write is lost"
    );
}

/// A `Fenced` ack means this producer's epoch was rejected — the delta was not
/// applied and the client must re-establish its producer identity, not throw
/// the write away.
#[tokio::test]
async fn fenced_ack_does_not_retire_the_unapplied_delta() {
    let origin = MockOrigin::bind().await;
    let client = make_client(&origin);
    let mock = Arc::new(MockDelegate::new());
    let _guard = spawn_loop(&client, &mock);

    let mut ws = origin.accept_handshaked().await;
    send_frame(
        &mut ws,
        SyncMessageType::DeltaAck,
        &delta_ack(7, nodedb_types::sync::wire::AckStatus::Fenced),
    )
    .await;

    // Fencing flips the client's own flag, which is the observable proof the
    // ack was dispatched before the acked-up-to assertion below.
    let fenced = client.as_ref();
    await_until(
        move || async move { fenced.is_fenced() },
        "the Fenced ack to fence the producer",
    )
    .await;

    assert_eq!(
        mock.acked_up_to(),
        0,
        "a Fenced ack retired a delta Origin never applied; the write is lost"
    );
}

#[tokio::test]
async fn dispatch_shape_delta_imports() {
    let origin = MockOrigin::bind().await;
    let client = make_client(&origin);
    let mock = Arc::new(MockDelegate::new());

    // Subscribed before the loop starts so the subscription is already in the
    // handshake the mock Origin answers.
    {
        let mut shapes = client.shapes().lock().await;
        shapes.subscribe(nodedb_types::sync::shape::ShapeDefinition {
            shape_id: "s1".into(),
            tenant_id: 1,
            shape_type: nodedb_types::sync::shape::ShapeType::Document {
                collection: "orders".into(),
                predicate: Vec::new(),
            },
            description: "test".into(),
            field_filter: vec![],
        });
    }

    let _guard = spawn_loop(&client, &mock);

    let mut ws = origin.accept_handshaked().await;
    let delta = nodedb_types::sync::wire::ShapeDeltaMsg {
        shape_id: "s1".into(),
        collection: "orders".into(),
        document_id: "o1".into(),
        operation: "INSERT".into(),
        delta: vec![1, 2, 3],
        row_intervals: Vec::new(),
        lsn: 50,
    };
    send_frame(&mut ws, SyncMessageType::ShapeDelta, &delta).await;

    let recorded = mock.as_ref();
    await_until(
        move || async move { recorded.imported().len() == 1 },
        "a ShapeDelta to be imported",
    )
    .await;

    assert_eq!(mock.imported()[0], ("orders".to_string(), vec![1, 2, 3]));

    let shapes = client.shapes().lock().await;
    assert_eq!(
        shapes
            .get("s1")
            .expect("subscription still present")
            .last_lsn,
        50
    );
}

/// A `ShapeDelta` the delegate fails to import is not acknowledged: the
/// shape's LSN stays put. The client asks Origin to resync the collection.
#[tokio::test]
async fn failed_shape_delta_import_requests_a_collection_resync() {
    let origin = MockOrigin::bind().await;
    let client = make_client(&origin);
    let mock = Arc::new(MockDelegate::new());
    mock.refuse_imports();
    {
        let mut shapes = client.shapes().lock().await;
        shapes.subscribe(nodedb_types::sync::shape::ShapeDefinition {
            shape_id: "s1".into(),
            tenant_id: 1,
            shape_type: nodedb_types::sync::shape::ShapeType::Document {
                collection: "orders".into(),
                predicate: Vec::new(),
            },
            description: "test".into(),
            field_filter: vec![],
        });
    }

    let _guard = spawn_loop(&client, &mock);

    let mut ws = origin.accept_handshaked().await;
    let delta = nodedb_types::sync::wire::ShapeDeltaMsg {
        shape_id: "s1".into(),
        collection: "orders".into(),
        document_id: "o1".into(),
        operation: "INSERT".into(),
        delta: vec![1, 2, 3],
        row_intervals: Vec::new(),
        lsn: 50,
    };
    send_frame(&mut ws, SyncMessageType::ShapeDelta, &delta).await;

    let mut resync = None;
    for _ in 0..16 {
        let frame = next_data_frame(&mut ws).await.expect("a client frame");
        if frame.msg_type == SyncMessageType::ResyncRequest {
            resync = Some(frame);
            break;
        }
    }
    let request: nodedb_types::sync::wire::ResyncRequestMsg = resync
        .expect("a ResyncRequest after the failed import")
        .decode_body()
        .expect("resync body");
    assert_eq!(request.collection, "orders");
    assert_eq!(request.shape_id, "s1");
    assert_eq!(request.from_mutation_id, 0, "the whole collection resyncs");
    assert!(mock.imported().is_empty());

    let shapes = client.shapes().lock().await;
    assert_ne!(
        shapes
            .get("s1")
            .expect("subscription still present")
            .last_lsn,
        50,
        "a delta that failed to import must not be acknowledged"
    );
}

/// A `ShapeSnapshot` for a held document shape reaches the delegate as the
/// rows it carries, to replace the shape's rows. A snapshot for a shape with
/// no row set of a collection (a vector shape) applies no row.
#[tokio::test]
async fn dispatch_shape_snapshot_applies_its_rows() {
    let origin = MockOrigin::bind().await;
    let client = make_client(&origin);
    let mock = Arc::new(MockDelegate::new());
    {
        let mut shapes = client.shapes().lock().await;
        shapes.subscribe(nodedb_types::sync::shape::ShapeDefinition {
            shape_id: "docs".into(),
            tenant_id: 1,
            shape_type: nodedb_types::sync::shape::ShapeType::Document {
                collection: "orders".into(),
                predicate: Vec::new(),
            },
            description: "test".into(),
            field_filter: vec![],
        });
        shapes.subscribe(nodedb_types::sync::shape::ShapeDefinition {
            shape_id: "vectors".into(),
            tenant_id: 1,
            shape_type: nodedb_types::sync::shape::ShapeType::Vector {
                collection: "orders".into(),
                field_name: None,
            },
            description: "test".into(),
            field_filter: vec![],
        });
    }
    let _guard = spawn_loop(&client, &mock);
    let mut ws = origin.accept_handshaked().await;

    let rows = nodedb_types::json_to_msgpack(&serde_json::json!([
        {"id": "o1", "data": {"status": "open"}, "valid_from_ms": 100, "valid_until_ms": 200},
        {"id": "o2", "data": {"status": "open"}, "valid_from_ms": 100, "valid_until_ms": 200},
    ]))
    .expect("encode snapshot rows");
    for (shape_id, data) in [("vectors", b"orders".to_vec()), ("docs", rows)] {
        let snapshot = nodedb_types::sync::wire::ShapeSnapshotMsg {
            shape_id: shape_id.into(),
            data,
            snapshot_lsn: 10,
            doc_count: 2,
        };
        send_frame(&mut ws, SyncMessageType::ShapeSnapshot, &snapshot).await;
    }

    let recorded = mock.as_ref();
    await_until(
        move || async move { !recorded.snapshots().is_empty() },
        "a ShapeSnapshot to be applied",
    )
    .await;
    assert_eq!(
        mock.snapshots(),
        vec![(
            "orders".to_string(),
            vec!["o1".to_string(), "o2".to_string()]
        )],
        "only the document shape's snapshot applies rows"
    );
}

/// A `CollectionResync` replaces the whole collection: its rows reach the
/// delegate with a scope that speaks for every row of the collection.
#[tokio::test]
async fn dispatch_collection_resync_replaces_the_collection() {
    let origin = MockOrigin::bind().await;
    let client = make_client(&origin);
    let mock = Arc::new(MockDelegate::new());
    let _guard = spawn_loop(&client, &mock);
    let mut ws = origin.accept_handshaked().await;

    let rows = nodedb_types::json_to_msgpack(&serde_json::json!([
        {"id": "o1", "data": {"status": "open"}, "valid_from_ms": 100, "valid_until_ms": 200},
    ]))
    .expect("encode resync rows");
    let resync = nodedb_types::sync::wire::CollectionResyncMsg {
        collection: "orders".into(),
        shape_ids: vec!["open".into(), "all".into()],
        data: rows,
        snapshot_lsn: 42,
        doc_count: 1,
    };
    send_frame(&mut ws, SyncMessageType::CollectionResync, &resync).await;

    let recorded = mock.as_ref();
    await_until(
        move || async move { !recorded.snapshots().is_empty() },
        "a CollectionResync to be applied",
    )
    .await;
    assert_eq!(
        mock.snapshots(),
        vec![("orders".to_string(), vec!["o1".to_string()])]
    );
    assert_eq!(
        mock.snapshot_scopes(),
        vec![nodedb_lite::sync::shape_snapshot::ShapeRowScope::whole_collection()],
        "a collection resync speaks for every row of the collection"
    );
}

#[tokio::test]
async fn dispatch_clock_sync() {
    let origin = MockOrigin::bind().await;
    let client = make_client(&origin);
    let mock = Arc::new(MockDelegate::new());
    let _guard = spawn_loop(&client, &mock);

    let mut ws = origin.accept_handshaked().await;
    let clock_msg = nodedb_types::sync::wire::VectorClockSyncMsg {
        clocks: {
            let mut m = std::collections::HashMap::new();
            m.insert("0000000000000001".to_string(), 99u64);
            m
        },
        sender_id: 0,
    };
    send_frame(&mut ws, SyncMessageType::VectorClockSync, &clock_msg).await;

    let synced = client.as_ref();
    await_until(
        move || async move { synced.clock().lock().await.get(1) == 99 },
        "a VectorClockSync to advance the local clock",
    )
    .await;
}

#[tokio::test]
async fn dispatch_collection_schema() {
    let origin = MockOrigin::bind().await;
    let client = make_client(&origin);
    let mock = Arc::new(MockDelegate::new());
    let _guard = spawn_loop(&client, &mock);

    let mut ws = origin.accept_handshaked().await;
    let msg = nodedb_types::sync::wire::CollectionSchemaSyncMsg {
        descriptor: nodedb_types::sync::wire::CollectionDescriptor {
            tenant_id: 1,
            database_id: nodedb_types::id::DatabaseId::new(1),
            name: "users".into(),
            collection_type: nodedb_types::collection::CollectionType::document(),
            bitemporal: false,
            crdt: false,
            fields: Vec::new(),
            primary: nodedb_types::PrimaryEngine::Document,
            vector_primary: None,
            partition_strategy: nodedb_types::PartitionStrategy::default(),
            declared_primary_key: Vec::new(),
            descriptor_version: 1,
            added_columns: Vec::new(),
        },
        creation_hlc: nodedb_types::hlc::Hlc::new(1, 0),
    };
    send_frame(&mut ws, SyncMessageType::CollectionSchema, &msg).await;

    let recorded = mock.as_ref();
    await_until(
        move || async move { recorded.imported_schemas() == vec!["users".to_string()] },
        "a CollectionSchema to be imported",
    )
    .await;
}

/// Origin sends server-originated writes as `RowPush`, carrying a row
/// post-image rather than Loro update bytes. Before this path existed the
/// frame hit the dispatcher's catch-all and was discarded as "unexpected
/// frame type from Origin", so nothing written on the server ever reached the
/// device.
#[tokio::test]
async fn dispatch_row_push_applies_the_row() {
    let origin = MockOrigin::bind().await;
    let client = make_client(&origin);
    let mock = Arc::new(MockDelegate::new());
    let _guard = spawn_loop(&client, &mock);

    let mut ws = origin.accept_handshaked().await;
    let msg = nodedb_types::sync::wire::RowPushMsg {
        collection: "orders".into(),
        document_id: "o-1".into(),
        payload: vec![0x80], // empty msgpack map
        op: nodedb_types::sync::wire::RowOp::Upsert,
        valid_from_ms: i64::MIN,
        valid_until_ms: i64::MAX,
        lsn: 7,
        peer_id: 1,
        sequence: 3,
        crdt_bytes: Vec::new(),
    };
    send_frame(&mut ws, SyncMessageType::RowPush, &msg).await;

    let recorded = mock.as_ref();
    await_until(
        move || async move { !recorded.applied_rows().is_empty() },
        "a RowPush to be applied",
    )
    .await;

    assert_eq!(
        mock.applied_rows(),
        vec![(
            "orders".to_string(),
            "o-1".to_string(),
            nodedb_types::sync::wire::RowOp::Upsert
        )],
        "a RowPush frame must be applied, not discarded as an unknown type"
    );
}

/// A delete carries an empty payload and must be applied as a removal, not
/// inferred from the payload being empty.
#[tokio::test]
async fn dispatch_row_push_carries_delete_explicitly() {
    let origin = MockOrigin::bind().await;
    let client = make_client(&origin);
    let mock = Arc::new(MockDelegate::new());
    let _guard = spawn_loop(&client, &mock);

    let mut ws = origin.accept_handshaked().await;
    let msg = nodedb_types::sync::wire::RowPushMsg {
        collection: "orders".into(),
        document_id: "o-2".into(),
        payload: Vec::new(),
        op: nodedb_types::sync::wire::RowOp::Delete,
        valid_from_ms: i64::MIN,
        valid_until_ms: i64::MAX,
        lsn: 8,
        peer_id: 1,
        sequence: 4,
        crdt_bytes: Vec::new(),
    };
    send_frame(&mut ws, SyncMessageType::RowPush, &msg).await;

    let recorded = mock.as_ref();
    await_until(
        move || async move { !recorded.applied_rows().is_empty() },
        "a RowPush delete to be applied",
    )
    .await;

    let applied = mock.applied_rows();
    assert_eq!(applied.len(), 1);
    assert_eq!(applied[0].2, nodedb_types::sync::wire::RowOp::Delete);
}

/// A `CollectionSchema` (0x13) frame for a collection must be sent before the
/// first `DeltaPush` frame for that collection, and later push ticks must NOT
/// re-announce it (per-session dedup via the announce tracker).
#[tokio::test]
async fn collection_schema_announced_before_first_delta_and_deduped() {
    let origin = MockOrigin::bind().await;
    let client = make_client(&origin);
    let mock = Arc::new(MockDelegate::new());

    mock.set_collection_meta(
        "widgets",
        CollectionMeta {
            name: "widgets".to_string(),
            collection_type: "document".to_string(),
            created_at_ms: 0,
            fields: Vec::new(),
            config_json: None,
            descriptor_json: None,
            bitemporal: false,
            crdt: false,
            descriptor_version: 1,
            type_guards: Vec::new(),
        },
    );
    // Never acknowledged, so the collection still has pending work on every
    // subsequent tick — the announce would repeat if it were not deduped.
    mock.set_pending(vec![PendingDelta {
        mutation_id: 1,
        collection: "widgets".to_string(),
        document_id: "d1".to_string(),
        delta_bytes: vec![9, 9, 9],
        seq: 0,
        valid_from_ms: None,
        valid_until_ms: None,
        interval_only: false,
        history_ordinal: None,
        local_intent: None,
    }]);

    let _guard = spawn_loop(&client, &mock);

    let mut ws = origin.accept_handshaked().await;
    let announce = next_data_frame(&mut ws).await.expect("the announce");
    assert_eq!(announce.msg_type, SyncMessageType::CollectionSchema);
    // Origin answers every announce with the collection's incarnation. The
    // delta waits for that answer.
    let mut answer: nodedb_types::sync::wire::CollectionSchemaSyncMsg =
        announce.decode_body().expect("announce body");
    answer.creation_hlc = nodedb_types::hlc::Hlc::new(4_000, 0);
    send_frame(&mut ws, SyncMessageType::CollectionSchema, &answer).await;

    let frames: Vec<_> = collect_frames_for(&mut ws, PUSH_OBSERVATION_WINDOW)
        .await
        .into_iter()
        .filter(|f| f.msg_type != SyncMessageType::PingPong)
        .collect();
    let first = frames.first().expect("a delta frame after the answer");
    assert_eq!(first.msg_type, SyncMessageType::DeltaPush);
    let push: nodedb_types::sync::wire::DeltaPushMsg = first.decode_body().expect("push body");
    assert_eq!(
        push.collection_incarnation,
        nodedb_types::hlc::Hlc::new(4_000, 0)
    );

    assert!(
        frames
            .iter()
            .all(|f| f.msg_type != SyncMessageType::CollectionSchema),
        "collection must be announced only once per session"
    );
}
