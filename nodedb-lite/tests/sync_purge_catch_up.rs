// SPDX-License-Identifier: Apache-2.0

//! Offline purge catch-up, end to end over a real WebSocket.
//!
//! 1. The handshake names the persisted watermark and the held collections.
//! 2. A `CollectionPurged` ahead of the ack drops the collection, and the
//!    ack's watermark is persisted.
//! 3. A purge of an earlier incarnation than the held one keeps it.
//! 4. A `DatabaseResync` ahead of the ack drops every held collection and
//!    re-subscribes the shapes.
//! 5. An ordinary connect subscribes every persisted shape, and a
//!    rate-limited subscribe goes out again.

#![cfg(feature = "sync")]

use std::sync::Arc;

use nodedb_lite::sync::{SyncClient, SyncConfig, SyncDelegate, run_sync_loop};
use nodedb_types::DatabaseId;
use nodedb_types::hlc::Hlc;
use nodedb_types::sync::shape::{ShapeDefinition, ShapeType};
use nodedb_types::sync::wire::{
    CollectionPurgedMsg, DatabaseResyncMsg, DatabaseResyncReason, ShapeSubscribeMsg, SyncFrame,
    SyncMessageType,
};

pub mod common;

use common::mock_delegate::MockDelegate;
use common::ws_origin::{MockOrigin, await_until, next_data_frame};

struct LoopGuard(tokio::task::JoinHandle<()>);

impl Drop for LoopGuard {
    fn drop(&mut self) {
        self.0.abort();
    }
}

fn start(origin: &MockOrigin, mock: &Arc<MockDelegate>) -> (Arc<SyncClient>, LoopGuard) {
    let client = Arc::new(SyncClient::new(SyncConfig::new(
        origin.url(),
        "test.jwt.token",
    )));
    let delegate: Arc<dyn SyncDelegate> = Arc::clone(mock) as _;
    let guard = LoopGuard(tokio::spawn(run_sync_loop(Arc::clone(&client), delegate)));
    (client, guard)
}

fn purge(name: &str, purge_index: u64, incarnation: Hlc) -> SyncFrame {
    let msg = CollectionPurgedMsg {
        tenant_id: 1,
        database_id: DatabaseId::DEFAULT,
        name: name.into(),
        purge_index,
        incarnation,
    };
    SyncFrame::try_encode(SyncMessageType::CollectionPurged, &msg).expect("encode purge")
}

async fn hold(mock: &MockDelegate, collection: &str, incarnation: Hlc) {
    SyncDelegate::persist_collection_incarnation(mock, collection, Some(incarnation))
        .await
        .expect("persist incarnation");
}

#[tokio::test]
async fn a_purge_ahead_of_the_ack_is_applied_before_the_watermark_moves() {
    let origin = MockOrigin::bind().await;
    let mock = Arc::new(MockDelegate::new());
    mock.set_server_watermark(5);
    hold(&mock, "orders", Hlc::new(10, 0)).await;
    let (_client, _guard) = start(&origin, &mock);

    let (_ws, handshake) = origin
        .accept_with_catch_up(&[purge("orders", 7, Hlc::new(10, 0))], 9)
        .await;
    assert_eq!(handshake.last_server_watermark, 5);
    assert!(handshake.vector_clock.contains_key("orders"));

    await_until(
        || async { mock.server_watermark() == 9 },
        "the ack's watermark to be persisted",
    )
    .await;
    assert_eq!(mock.purged(), vec!["orders".to_string()]);
    assert_eq!(mock.stored_incarnation("orders"), None);
}

#[tokio::test]
async fn a_purge_of_an_earlier_incarnation_keeps_the_held_one() {
    let origin = MockOrigin::bind().await;
    let mock = Arc::new(MockDelegate::new());
    mock.set_server_watermark(5);
    hold(&mock, "orders", Hlc::new(20, 0)).await;
    let (_client, _guard) = start(&origin, &mock);

    let (_ws, _) = origin
        .accept_with_catch_up(&[purge("orders", 7, Hlc::new(10, 0))], 9)
        .await;
    await_until(
        || async { mock.server_watermark() == 9 },
        "the ack's watermark to be persisted",
    )
    .await;
    assert!(mock.purged().is_empty(), "a newer incarnation was purged");
    assert_eq!(mock.stored_incarnation("orders"), Some(Hlc::new(20, 0)));
}

#[tokio::test]
async fn a_database_resync_drops_every_held_collection_and_resubscribes() {
    let origin = MockOrigin::bind().await;
    let mock = Arc::new(MockDelegate::new());
    mock.set_server_watermark(5);
    hold(&mock, "orders", Hlc::new(10, 0)).await;
    let (client, _guard) = start(&origin, &mock);
    client.shapes().lock().await.subscribe(ShapeDefinition {
        shape_id: "all-orders".into(),
        tenant_id: 1,
        shape_type: ShapeType::Document {
            collection: "orders".into(),
            predicate: Vec::new(),
        },
        description: String::new(),
        field_filter: vec![],
    });

    let resync = DatabaseResyncMsg {
        tenant_id: 1,
        database_id: DatabaseId::DEFAULT,
        reason: DatabaseResyncReason::BelowRetentionFloor {
            client_watermark: 5,
            retention_floor: 8,
        },
    };
    let frame =
        SyncFrame::try_encode(SyncMessageType::DatabaseResync, &resync).expect("encode resync");
    let (mut ws, _) = origin.accept_with_catch_up(&[frame], 12).await;

    await_until(
        || async { mock.server_watermark() == 12 },
        "the ack's watermark to be persisted",
    )
    .await;
    assert_eq!(mock.local_state_drops(), vec!["orders".to_string()]);
    assert!(mock.purged().is_empty(), "a resync fires no purge handler");
    assert!(
        client.shapes().lock().await.is_subscribed("all-orders"),
        "a resync keeps the shape definition"
    );

    loop {
        let frame = next_data_frame(&mut ws)
            .await
            .expect("client closed before re-subscribing");
        if frame.msg_type == SyncMessageType::ShapeSubscribe {
            let msg: ShapeSubscribeMsg = frame.decode_body().expect("subscribe decodes");
            assert_eq!(msg.shape.shape_id, "all-orders");
            break;
        }
    }
}

fn orders_shape(id: &str) -> ShapeDefinition {
    ShapeDefinition {
        shape_id: id.into(),
        tenant_id: 1,
        shape_type: ShapeType::Document {
            collection: "orders".into(),
            predicate: Vec::new(),
        },
        description: String::new(),
        field_filter: vec![],
    }
}

/// An ordinary connect subscribes every persisted shape after the ack, and
/// a rate-limited subscribe goes out again.
#[tokio::test]
async fn a_connect_subscribes_every_persisted_shape_and_retries_a_rate_limited_one() {
    let origin = MockOrigin::bind().await;
    let mock = Arc::new(MockDelegate::new());
    mock.set_persisted_shapes(vec![orders_shape("stored")]);
    let (client, _guard) = start(&origin, &mock);

    let (mut ws, _) = origin.accept_with_catch_up(&[], 3).await;
    let subscribed = loop {
        let frame = next_data_frame(&mut ws)
            .await
            .expect("client closed before subscribing");
        if frame.msg_type == SyncMessageType::ShapeSubscribe {
            let msg: ShapeSubscribeMsg = frame.decode_body().expect("subscribe decodes");
            break msg.shape.shape_id;
        }
    };
    assert_eq!(subscribed, "stored");
    assert!(client.shapes().lock().await.is_subscribed("stored"));

    let refusal = nodedb_types::sync::wire::ShapeSnapshotRejectMsg {
        shape_id: "stored".into(),
        refusal: nodedb_types::sync::wire::ShapeSnapshotRefusal::RateLimited,
        detail: "slow down".into(),
    };
    common::ws_origin::send_frame(&mut ws, SyncMessageType::ShapeSnapshotReject, &refusal).await;
    loop {
        let frame = next_data_frame(&mut ws)
            .await
            .expect("client closed before retrying the subscribe");
        if frame.msg_type == SyncMessageType::ShapeSubscribe {
            let msg: ShapeSubscribeMsg = frame.decode_body().expect("subscribe decodes");
            assert_eq!(msg.shape.shape_id, "stored");
            break;
        }
    }
    assert_eq!(
        mock.persisted_shapes()
            .into_iter()
            .map(|s| s.shape_id)
            .collect::<Vec<_>>(),
        vec!["stored".to_string()],
        "the connect persisted the shape set"
    );
}
