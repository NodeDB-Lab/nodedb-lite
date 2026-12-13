// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use nodedb_types::error::ErrorCode;
use nodedb_types::sync::shape::{ShapeDefinition, ShapeType};

use crate::sync::SyncCatchUpDelegate;
use crate::sync::SyncConfig;
use crate::sync::client::TokenProvider;
use crate::{LiteConfig, NodeDbLite, PagedbStorageMem};

fn shape(id: &str) -> ShapeDefinition {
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

#[tokio::test]
async fn start_sync_enforces_fail_closed_and_allows_trust_or_provider() {
    let db = NodeDbLite::open_with_config(
        PagedbStorageMem::open_in_memory().await.unwrap(),
        LiteConfig {
            auto_flush_ms: 0,
            sync_enabled: true,
            ..LiteConfig::default()
        },
    )
    .await
    .unwrap();

    let err = db
        .start_sync(SyncConfig::new("ws://127.0.0.1:1/sync", ""))
        .err()
        .expect("empty token without trust mode must fail");
    assert_eq!(err.code(), ErrorCode::CONFIG, "{err}");
    assert!(db.sync_client().is_none());

    // Trust mode opt-in succeeds.
    let client = db
        .start_sync(SyncConfig::new("ws://127.0.0.1:1/sync", "").with_trust_mode(true))
        .unwrap()
        .expect("trust mode starts sync");
    assert!(db.sync_client().is_some());
    assert_eq!(client.current_token().await, "");
    assert!(db.stop_sync().await);
    assert!(db.sync_client().is_none());

    // Token provider with empty initial token also succeeds.
    let provider: TokenProvider = Arc::new(|| Box::pin(async { Some("provided".into()) }));
    let client2 = db
        .start_sync(SyncConfig::new("ws://127.0.0.1:1/sync", "").with_token_provider(provider, 0))
        .unwrap()
        .expect("token provider starts sync");
    assert!(Arc::ptr_eq(&db.sync_client().unwrap(), &client2));

    db.shutdown().await;
    assert!(db.sync_client().is_none());
}

#[tokio::test]
async fn subscribe_and_unsubscribe_shape_persist_and_sync_with_client() {
    let db = NodeDbLite::open_with_config(
        PagedbStorageMem::open_in_memory().await.unwrap(),
        LiteConfig {
            auto_flush_ms: 0,
            sync_enabled: true,
            ..LiteConfig::default()
        },
    )
    .await
    .unwrap();

    // Pre-start_sync: persisted in storage, returns false for unknown shape.
    db.subscribe_shape(shape("pre")).await.unwrap();
    assert_eq!(db.load_shapes().await.len(), 1);
    assert!(!db.unsubscribe_shape("missing").await.unwrap());

    let client = db
        .start_sync(SyncConfig::new("ws://127.0.0.1:1/sync", "jwt"))
        .unwrap()
        .expect("sync started");

    // Live subscribe and unsubscribe update ShapeManager + storage + unsubscribe queue.
    db.subscribe_shape(shape("live")).await.unwrap();
    assert!(client.shapes().lock().await.is_subscribed("live"));
    assert_eq!(db.load_shapes().await.len(), 2);

    assert!(db.unsubscribe_shape("live").await.unwrap());
    assert!(!client.shapes().lock().await.is_subscribed("live"));
    assert_eq!(db.load_shapes().await.len(), 1);

    // Pre-existing persisted shape can also be unsubscribed cleanly.
    assert!(db.unsubscribe_shape("pre").await.unwrap());
    assert!(db.load_shapes().await.is_empty());

    db.shutdown().await;
}

#[tokio::test]
async fn concurrent_shape_subscribe_unsubscribe_and_connect_persist_stay_consistent() {
    let db = NodeDbLite::open_with_config(
        PagedbStorageMem::open_in_memory().await.unwrap(),
        LiteConfig {
            auto_flush_ms: 0,
            sync_enabled: true,
            ..LiteConfig::default()
        },
    )
    .await
    .unwrap();

    let client = db
        .start_sync(SyncConfig::new("ws://127.0.0.1:1/sync", "jwt"))
        .unwrap()
        .expect("sync started");

    let mut handles = Vec::new();
    for round in 0..16 {
        let db_sub = Arc::clone(&db);
        let id = format!("s-{round}");
        handles.push(tokio::spawn(async move {
            db_sub.subscribe_shape(shape(&id)).await.unwrap();
        }));
    }
    for round in (0..16).step_by(2) {
        let db_unsub = Arc::clone(&db);
        let id = format!("s-{round}");
        handles.push(tokio::spawn(async move {
            let _ = db_unsub.unsubscribe_shape(&id).await.unwrap();
        }));
    }
    let db_sync = Arc::clone(&db);
    let client_sync = Arc::clone(&client);
    handles.push(tokio::spawn(async move {
        let _guard = client_sync.lock_shapes().await;
        let persisted = db_sync.load_shapes_unlocked().await;
        client_sync.adopt_persisted_shapes(persisted).await;
        let defs = client_sync.shape_definitions().await;
        db_sync.persist_shapes_unlocked(&defs).await.unwrap();
    }));

    for handle in handles {
        handle.await.unwrap();
    }

    let mut persisted_ids: Vec<String> = db
        .load_shapes()
        .await
        .into_iter()
        .map(|s| s.shape_id)
        .collect();
    persisted_ids.sort();
    let mut live_ids = client.shapes().lock().await.active_shape_ids();
    live_ids.sort();
    assert_eq!(persisted_ids, live_ids);

    db.shutdown().await;
}
