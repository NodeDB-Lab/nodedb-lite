// SPDX-License-Identifier: Apache-2.0

//! Collection incarnations, announce refusals, the token refresh hint, and
//! the sync wire version, end to end over a real WebSocket.
//!
//! Each test runs the public `run_sync_loop` against a mock Origin on
//! loopback and plays Origin's side of the protocol by hand.

#![cfg(feature = "sync")]

use std::sync::Arc;
use std::time::Duration;

use nodedb_lite::engine::crdt::engine::PendingDelta;
use nodedb_lite::nodedb::CollectionMeta;
use nodedb_lite::sync::{SyncClient, SyncConfig, SyncDelegate, SyncFault, run_sync_loop};
use nodedb_types::hlc::Hlc;
use nodedb_types::sync::compensation::CompensationHint;
use nodedb_types::sync::wire::{
    CollectionSchemaRefusal, CollectionSchemaRejectMsg, CollectionSchemaSyncMsg, DeltaPushMsg,
    DeltaRejectMsg, SYNC_WIRE_VERSION, SyncFrame, SyncMessageType, TokenRefreshMsg,
    TokenRefreshRequiredMsg,
};

pub mod common;

use common::mock_delegate::MockDelegate;
use common::ws_origin::{
    MockOrigin, OriginSocket, await_until, collect_frames_for, next_data_frame, send_frame,
};

/// Window for a negative assertion on outbound traffic: several push ticks.
const QUIET_WINDOW: Duration = Duration::from_millis(600);

const COLLECTION: &str = "widgets";

struct LoopGuard(tokio::task::JoinHandle<()>);

impl Drop for LoopGuard {
    fn drop(&mut self) {
        self.0.abort();
    }
}

fn spawn_loop(client: &Arc<SyncClient>, mock: &Arc<MockDelegate>) -> LoopGuard {
    let delegate: Arc<dyn SyncDelegate> = Arc::clone(mock) as _;
    LoopGuard(tokio::spawn(run_sync_loop(Arc::clone(client), delegate)))
}

fn client_for(origin: &MockOrigin) -> Arc<SyncClient> {
    Arc::new(SyncClient::new(SyncConfig::new(origin.url(), "test.jwt")))
}

/// A mock delegate with one pending delta for [`COLLECTION`].
fn mock_with_pending() -> Arc<MockDelegate> {
    let mock = Arc::new(MockDelegate::new());
    mock.set_collection_meta(
        COLLECTION,
        CollectionMeta {
            name: COLLECTION.to_string(),
            collection_type: "document".to_string(),
            created_at_ms: 0,
            fields: Vec::new(),
            config_json: None,
            descriptor_json: None,
            bitemporal: false,
            crdt: true,
            descriptor_version: 1,
            type_guards: Vec::new(),
        },
    );
    mock.set_pending(vec![PendingDelta {
        mutation_id: 1,
        collection: COLLECTION.to_string(),
        document_id: "d1".to_string(),
        delta_bytes: vec![9, 9, 9],
        seq: 0,
        valid_from_ms: None,
        valid_until_ms: None,
        interval_only: false,
        history_ordinal: None,
        local_intent: None,
    }]);
    mock
}

/// Read the client's announce of [`COLLECTION`].
async fn expect_announce(ws: &mut OriginSocket) -> CollectionSchemaSyncMsg {
    let frame = next_data_frame(ws).await.expect("an announce");
    assert_eq!(frame.msg_type, SyncMessageType::CollectionSchema);
    let msg: CollectionSchemaSyncMsg = frame.decode_body().expect("announce body");
    assert_eq!(msg.descriptor.name, COLLECTION);
    assert_eq!(msg.creation_hlc, Hlc::ZERO, "a client announce states none");
    msg
}

/// Answer an announce with `incarnation`, as Origin does.
async fn answer(ws: &mut OriginSocket, mut announce: CollectionSchemaSyncMsg, incarnation: Hlc) {
    announce.creation_hlc = incarnation;
    send_frame(ws, SyncMessageType::CollectionSchema, &announce).await;
}

async fn expect_push(ws: &mut OriginSocket) -> DeltaPushMsg {
    let frame = next_data_frame(ws).await.expect("a delta push");
    assert_eq!(frame.msg_type, SyncMessageType::DeltaPush);
    frame.decode_body().expect("push body")
}

fn data_frames(frames: Vec<SyncFrame>) -> Vec<SyncFrame> {
    frames
        .into_iter()
        .filter(|f| f.msg_type != SyncMessageType::PingPong)
        .collect()
}

/// The announce answer sets the incarnation, stores it, and every delta for
/// the collection states it. Before the answer, no delta goes out.
#[tokio::test]
async fn an_announce_answer_sets_the_incarnation_a_delta_carries() {
    let origin = MockOrigin::bind().await;
    let client = client_for(&origin);
    let mock = mock_with_pending();
    let _guard = spawn_loop(&client, &mock);

    let mut ws = origin.accept_handshaked().await;
    let announce = expect_announce(&mut ws).await;
    let held_back = data_frames(collect_frames_for(&mut ws, QUIET_WINDOW).await);
    assert!(
        held_back.is_empty(),
        "a delta went out before Origin answered the announce: {:?}",
        held_back.iter().map(|f| f.msg_type).collect::<Vec<_>>()
    );

    let incarnation = Hlc::new(1_700_000_000_000_000_000, 2);
    answer(&mut ws, announce, incarnation).await;
    let push = expect_push(&mut ws).await;
    assert_eq!(push.collection, COLLECTION);
    assert_eq!(push.collection_incarnation, incarnation);
    assert_eq!(
        client.collection_incarnation(COLLECTION).await,
        Some(incarnation)
    );
    assert_eq!(mock.stored_incarnation(COLLECTION), Some(incarnation));
    assert_eq!(mock.imported_schemas(), vec![COLLECTION.to_string()]);
}

/// A restart reloads the stored incarnation. An answer with the same one
/// keeps the local state. An answer with another one means Origin dropped
/// and created the collection again: the local state is dropped first.
#[tokio::test]
async fn a_restart_keeps_the_incarnation_and_detects_a_recreated_collection() {
    let origin = MockOrigin::bind().await;
    let mock = mock_with_pending();
    let first = Hlc::new(1_000, 0);

    {
        let client = client_for(&origin);
        let _guard = spawn_loop(&client, &mock);
        let mut ws = origin.accept_handshaked().await;
        let announce = expect_announce(&mut ws).await;
        answer(&mut ws, announce, first).await;
        expect_push(&mut ws).await;
    }

    // Same storage, new client: the restart.
    {
        let client = client_for(&origin);
        let _guard = spawn_loop(&client, &mock);
        let mut ws = origin.accept_handshaked().await;
        let announce = expect_announce(&mut ws).await;
        assert_eq!(client.collection_incarnation(COLLECTION).await, Some(first));
        answer(&mut ws, announce, first).await;
        let push = expect_push(&mut ws).await;
        assert_eq!(push.collection_incarnation, first);
        assert!(mock.dropped_collections().is_empty());
    }

    {
        let client = client_for(&origin);
        let _guard = spawn_loop(&client, &mock);
        let mut ws = origin.accept_handshaked().await;
        let announce = expect_announce(&mut ws).await;
        let recreated = Hlc::new(2_000, 0);
        answer(&mut ws, announce, recreated).await;

        let observed = Arc::clone(&client);
        await_until(
            move || {
                let observed = Arc::clone(&observed);
                async move { observed.collection_incarnation(COLLECTION).await == Some(recreated) }
            },
            "the recreated incarnation to be held",
        )
        .await;
        assert_eq!(mock.dropped_collections(), vec![COLLECTION.to_string()]);
        assert_eq!(mock.stored_incarnation(COLLECTION), Some(recreated));
        let after = data_frames(collect_frames_for(&mut ws, QUIET_WINDOW).await);
        assert!(
            after
                .iter()
                .all(|f| f.msg_type != SyncMessageType::DeltaPush),
            "a delta of the dropped incarnation went out"
        );
    }
}

/// A delta reject for the held incarnation drops the collection's local
/// state, forgets the incarnation, and announces the collection again. No
/// policy rollback runs: the row was not at fault.
#[tokio::test]
async fn a_stale_incarnation_reject_drops_the_local_state_and_reannounces() {
    let origin = MockOrigin::bind().await;
    let client = client_for(&origin);
    let mock = mock_with_pending();
    let _guard = spawn_loop(&client, &mock);

    let mut ws = origin.accept_handshaked().await;
    let announce = expect_announce(&mut ws).await;
    answer(&mut ws, announce, Hlc::new(1_000, 0)).await;
    let push = expect_push(&mut ws).await;

    send_frame(
        &mut ws,
        SyncMessageType::DeltaReject,
        &DeltaRejectMsg {
            mutation_id: push.mutation_id,
            reason: "collection 'widgets' was dropped and created again".into(),
            compensation: Some(CompensationHint::Custom {
                constraint: "collection_incarnation".into(),
                detail: "drop the local state of the collection and sync it again".into(),
            }),
        },
    )
    .await;

    let announce = expect_announce(&mut ws).await;
    assert_eq!(mock.dropped_collections(), vec![COLLECTION.to_string()]);
    assert_eq!(client.collection_incarnation(COLLECTION).await, None);
    assert_eq!(mock.stored_incarnation(COLLECTION), None);
    assert!(
        mock.rejected().is_empty(),
        "a stale incarnation must not run policy rollback"
    );
    assert!(mock.pending_deltas().is_empty());

    answer(&mut ws, announce, Hlc::new(3_000, 0)).await;
    let observed = Arc::clone(&client);
    await_until(
        move || {
            let observed = Arc::clone(&observed);
            async move {
                observed.collection_incarnation(COLLECTION).await == Some(Hlc::new(3_000, 0))
            }
        },
        "the current incarnation to be learned",
    )
    .await;
}

/// A retryable `CollectionSchemaReject` announces again after a backoff,
/// records no fault, and holds the delta until an answer arrives.
#[tokio::test]
async fn a_retryable_schema_reject_announces_again() {
    let origin = MockOrigin::bind().await;
    let client = client_for(&origin);
    let mock = mock_with_pending();
    let _guard = spawn_loop(&client, &mock);

    let mut ws = origin.accept_handshaked().await;
    expect_announce(&mut ws).await;
    send_frame(
        &mut ws,
        SyncMessageType::CollectionSchemaReject,
        &CollectionSchemaRejectMsg {
            name: COLLECTION.into(),
            refusal: CollectionSchemaRefusal::Unavailable,
            detail: "no leader".into(),
        },
    )
    .await;

    let announce = expect_announce(&mut ws).await;
    assert!(client.sync_faults().await.is_empty());
    answer(&mut ws, announce, Hlc::new(1_000, 0)).await;
    let push = expect_push(&mut ws).await;
    assert_eq!(push.collection_incarnation, Hlc::new(1_000, 0));
}

/// A permanent `CollectionSchemaReject` holds the collection's deltas and
/// surfaces a fault. The collection is not announced again this session.
#[tokio::test]
async fn a_permanent_schema_reject_is_a_fault_and_holds_the_deltas() {
    let origin = MockOrigin::bind().await;
    let client = client_for(&origin);
    let mock = mock_with_pending();
    let _guard = spawn_loop(&client, &mock);

    let mut ws = origin.accept_handshaked().await;
    expect_announce(&mut ws).await;
    send_frame(
        &mut ws,
        SyncMessageType::CollectionSchemaReject,
        &CollectionSchemaRejectMsg {
            name: COLLECTION.into(),
            refusal: CollectionSchemaRefusal::PermissionDenied,
            detail: "no read permission".into(),
        },
    )
    .await;

    let observed = Arc::clone(&client);
    await_until(
        move || {
            let observed = Arc::clone(&observed);
            async move { !observed.sync_faults().await.is_empty() }
        },
        "the refusal to be recorded",
    )
    .await;
    assert_eq!(
        client.sync_faults().await,
        vec![SyncFault::CollectionRefused {
            collection: COLLECTION.into(),
            refusal: CollectionSchemaRefusal::PermissionDenied,
            detail: "no read permission".into(),
        }]
    );
    let after = data_frames(collect_frames_for(&mut ws, QUIET_WINDOW).await);
    assert!(
        after.is_empty(),
        "a refused collection sent {:?}",
        after.iter().map(|f| f.msg_type).collect::<Vec<_>>()
    );
    assert_eq!(mock.pending_deltas().len(), 1, "the delta stays queued");
}

/// `TokenRefreshRequired` with a token provider sends a `TokenRefresh`
/// carrying the provider's token.
#[tokio::test]
async fn a_token_refresh_hint_sends_a_refresh() {
    let origin = MockOrigin::bind().await;
    let provider: nodedb_lite::sync::client::TokenProvider =
        Arc::new(|| Box::pin(async { Some("fresh.jwt".to_string()) }));
    let client = Arc::new(SyncClient::new(
        SyncConfig::new(origin.url(), "test.jwt").with_token_provider(provider, 0),
    ));
    let mock = Arc::new(MockDelegate::new());
    let _guard = spawn_loop(&client, &mock);

    let mut ws = origin.accept_handshaked().await;
    send_frame(
        &mut ws,
        SyncMessageType::TokenRefreshRequired,
        &TokenRefreshRequiredMsg {
            expires_in_secs: 30,
        },
    )
    .await;
    let frame = next_data_frame(&mut ws).await.expect("a token refresh");
    assert_eq!(frame.msg_type, SyncMessageType::TokenRefresh);
    let refresh: TokenRefreshMsg = frame.decode_body().expect("refresh body");
    assert_eq!(refresh.new_token, "fresh.jwt");
}

/// `TokenRefreshRequired` without a token provider is a fault.
#[tokio::test]
async fn a_token_refresh_hint_without_a_provider_is_a_fault() {
    let origin = MockOrigin::bind().await;
    let client = client_for(&origin);
    let mock = Arc::new(MockDelegate::new());
    let _guard = spawn_loop(&client, &mock);

    let mut ws = origin.accept_handshaked().await;
    send_frame(
        &mut ws,
        SyncMessageType::TokenRefreshRequired,
        &TokenRefreshRequiredMsg { expires_in_secs: 9 },
    )
    .await;
    let observed = Arc::clone(&client);
    await_until(
        move || {
            let observed = Arc::clone(&observed);
            async move {
                observed.sync_faults().await
                    == vec![SyncFault::TokenRefreshUnavailable { expires_in_secs: 9 }]
            }
        },
        "the missing provider to be a fault",
    )
    .await;
}

/// An Origin at another sync wire version refuses the handshake. The sync
/// loop stops and the mismatch is a fault.
#[tokio::test]
async fn another_wire_version_stops_the_sync_loop() {
    let origin = MockOrigin::bind().await;
    let client = client_for(&origin);
    let mock = Arc::new(MockDelegate::new());
    let delegate: Arc<dyn SyncDelegate> = Arc::clone(&mock) as _;
    let handle = tokio::spawn(run_sync_loop(Arc::clone(&client), delegate));

    let _ws = origin.accept_with_wire_version(SYNC_WIRE_VERSION + 1).await;
    tokio::time::timeout(Duration::from_secs(5), handle)
        .await
        .expect("the sync loop stops")
        .expect("the sync loop task");
    assert_eq!(
        client.sync_faults().await,
        vec![SyncFault::WireVersion(
            nodedb_types::sync::wire::SyncWireVersionMismatch {
                client: SYNC_WIRE_VERSION,
                server: SYNC_WIRE_VERSION + 1,
            }
        )]
    );
}

#[tokio::test]
async fn a_new_client_reannounces_a_forgotten_incarnation_without_pending_deltas() {
    let origin = MockOrigin::bind().await;
    let mock = mock_with_pending();
    mock.set_pending(Vec::new());
    SyncDelegate::persist_collection_incarnation(&*mock, COLLECTION, None)
        .await
        .expect("persist reannouncement");
    let client = client_for(&origin);
    let _guard = spawn_loop(&client, &mock);
    let mut ws = origin.accept_handshaked().await;
    let announce = expect_announce(&mut ws).await;
    answer(&mut ws, announce, Hlc::new(4_000, 0)).await;
    let observed = Arc::clone(&client);
    await_until(move || {
        let observed = Arc::clone(&observed);
        async move { observed.collection_incarnation(COLLECTION).await == Some(Hlc::new(4_000, 0)) }
    }, "the current incarnation to be learned").await;
    assert!(mock.pending_collection_reannouncements().await.is_empty());
    assert!(mock.pending_deltas().is_empty());
    assert!(data_frames(collect_frames_for(&mut ws, QUIET_WINDOW).await).is_empty());
}
