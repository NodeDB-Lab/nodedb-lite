// SPDX-License-Identifier: Apache-2.0

//! Snapshot CoW isolation and structural-epoch invalidation tests for `CrdtEngine`.

use std::sync::{Arc, Mutex};

use loro::LoroValue;
use nodedb_client::NodeDb;
use nodedb_types::document::Document;
use nodedb_types::error::{ErrorCode, NodeDbError};
use nodedb_types::value::Value;

use super::super::{CrdtEngine, crdt_view, crdt_view_for_collection};
use super::CrdtUnitWrite;
use super::test_support::{crdt_memory, publish};
use crate::error::LiteError;
use crate::storage::engine::StorageEngine;
use crate::storage::pinned_read::{PinnedRead, SharedPin};
use crate::storage::publish_hook::CommitId;
use crate::storage::snapshot::SnapshotCore;
use crate::storage::snapshot_scope::with_snapshot_scope;
use crate::{LiteConfig, NodeDbLite, PagedbStorageMem};

fn wired_crdt(peer_id: u64) -> (Arc<Mutex<CrdtEngine>>, Arc<SnapshotCore>) {
    let crdt = Arc::new(Mutex::new(CrdtEngine::new(peer_id).expect("crdt engine")));
    let snapshots = Arc::new(SnapshotCore::starting_at(0));
    {
        let guard = crdt.lock().expect("crdt lock");
        guard.set_snapshots(&snapshots);
        snapshots.set_crdt_published(&guard.published_handle());
    }
    (crdt, snapshots)
}

fn capture_unpinned(snapshots: &Arc<SnapshotCore>, commit: u64) -> SharedPin {
    SharedPin::new(PinnedRead::unpinned(
        snapshots.capture(CommitId::new(commit)),
    ))
}

async fn open_test_db() -> Arc<NodeDbLite<PagedbStorageMem>> {
    let storage = PagedbStorageMem::open_in_memory().await.expect("storage");
    NodeDbLite::open_with_config(
        storage,
        LiteConfig {
            auto_flush_ms: 0,
            sync_enabled: true,
            ..LiteConfig::default()
        },
    )
    .await
    .expect("open db")
}

#[tokio::test]
#[allow(clippy::await_holding_lock)]
async fn snapshot_reads_pre_commit_state_and_does_not_lock_crdt_engine() {
    let (crdt, snapshots) = wired_crdt(1);
    {
        let mut engine = crdt.lock().expect("crdt lock");
        engine
            .upsert("docs", "d1", &[("v", LoroValue::I64(1))])
            .expect("d1");
        engine
            .upsert("docs", "d2", &[("v", LoroValue::I64(2))])
            .expect("d2");
    }

    let pin = capture_unpinned(&snapshots, 1);

    // Mutate via upsert, delete, prepared unit publish, and remote delta import after capture.
    let remote_bytes = {
        let mut remote = CrdtEngine::new(9).expect("remote engine");
        remote
            .upsert("docs", "d4", &[("v", LoroValue::I64(40))])
            .expect("remote d4");
        remote.export_snapshot("docs").expect("export")
    };
    {
        let mut engine = crdt.lock().expect("crdt lock");
        engine
            .upsert("docs", "d1", &[("v", LoroValue::I64(10))])
            .expect("update d1");
        engine.delete("docs", "d2").expect("delete d2");
        let unit = engine
            .prepare_unit(
                "docs",
                &[("d3", CrdtUnitWrite::Upsert(&[("v", LoroValue::I64(30))]))],
                true,
                crdt_memory(),
            )
            .expect("prepare unit");
        publish(&mut engine, unit);
        engine
            .import_remote("docs", &remote_bytes)
            .expect("import remote");
    }

    // Hold `Mutex<CrdtEngine>` across scoped snapshot reads to prove readers never
    // contend with writers on the engine mutex.
    let _writer_lock = crdt.lock().expect("writer holds crdt lock");
    with_snapshot_scope(SharedPin::clone(&pin), async {
        let view = crdt_view_for_collection(&crdt, "docs").expect("scoped view");
        assert_eq!(view.read_field("docs", "d1", "v"), Some(LoroValue::I64(1)));
        assert_eq!(view.read_field("docs", "d2", "v"), Some(LoroValue::I64(2)));
        assert!(!view.exists("docs", "d3"));
        assert!(!view.exists("docs", "d4"));
        let mut ids = view.list_ids("docs");
        ids.sort();
        assert_eq!(ids, vec!["d1", "d2"]);
        let snap = view.export_snapshot("docs").expect("published snapshot");
        assert!(!snap.is_empty());
    })
    .await;
    drop(_writer_lock);

    // Outside the scope, `crdt_view` sees all committed mutations.
    let latest = crdt_view(&crdt).expect("latest view");
    assert_eq!(
        latest.read_field("docs", "d1", "v"),
        Some(LoroValue::I64(10))
    );
    assert!(!latest.exists("docs", "d2"));
    assert_eq!(
        latest.read_field("docs", "d3", "v"),
        Some(LoroValue::I64(30))
    );
    assert_eq!(
        latest.read_field("docs", "d4", "v"),
        Some(LoroValue::I64(40))
    );
}

#[tokio::test]
async fn compact_history_preserves_captured_cell_and_bumps_structural_seq() {
    let (crdt, snapshots) = wired_crdt(2);
    let v1 = {
        let mut engine = crdt.lock().expect("crdt lock");
        engine
            .upsert("items", "i1", &[("v", LoroValue::I64(1))])
            .expect("v1");
        let v1 = engine.state("items").expect("state").oplog_version_vector();
        engine
            .upsert("items", "i1", &[("v", LoroValue::I64(2))])
            .expect("v2");
        v1
    };

    let pin = capture_unpinned(&snapshots, 1);
    let captured_cell = Arc::clone(
        pin.crdt()
            .expect("pin crdt")
            .state("items")
            .expect("captured items cell"),
    );

    crdt.lock()
        .expect("crdt lock")
        .compact_history()
        .expect("compact_history");

    // Captured cell remained CoW-immutable and kept full pre-compaction history.
    assert_eq!(
        captured_cell.read_field("items", "i1", "v"),
        Some(LoroValue::I64(2))
    );
    assert_eq!(
        captured_cell
            .read_at_version("items", "i1", &v1)
            .expect("historical read on frozen cell"),
        Some(LoroValue::Map(
            vec![("v".to_string(), LoroValue::I64(1))].into()
        ))
    );

    // Open pin for `items` reports `SnapshotInvalidated` (`40001`).
    let err = pin.check_collection("items").expect_err("invalidated");
    assert!(matches!(
        &err,
        LiteError::SnapshotInvalidated { collection } if collection == "items"
    ));
    assert_eq!(NodeDbError::from(err).code(), ErrorCode::WRITE_CONFLICT);

    let scoped_err = with_snapshot_scope(SharedPin::clone(&pin), async {
        crdt_view_for_collection(&crdt, "items").err()
    })
    .await
    .expect("scoped read must fail after compaction");
    assert!(matches!(
        scoped_err,
        LiteError::SnapshotInvalidated { ref collection } if collection == "items"
    ));
}

#[tokio::test]
async fn local_only_compact_history_preserves_captured_cell_and_bumps_structural_seq() {
    let (crdt, snapshots) = wired_crdt(3);
    {
        let mut engine = crdt.lock().expect("crdt lock");
        engine.set_local_only(true);
        engine
            .upsert("notes", "n1", &[("body", LoroValue::String("v1".into()))])
            .expect("n1");
    }

    let pin = capture_unpinned(&snapshots, 1);
    let captured_cell = Arc::clone(
        pin.crdt()
            .expect("pin crdt")
            .state("notes")
            .expect("captured notes cell"),
    );

    crdt.lock()
        .expect("crdt lock")
        .compact_history()
        .expect("local compact_history");

    assert_eq!(
        captured_cell.read_field("notes", "n1", "body"),
        Some(LoroValue::String("v1".into()))
    );
    assert!(matches!(
        pin.check_collection("notes"),
        Err(LiteError::SnapshotInvalidated { ref collection }) if collection == "notes"
    ));
}

#[tokio::test]
async fn compact_at_version_forget_and_rotate_leave_cell_immutable_and_invalidate_pins() {
    let (crdt, snapshots) = wired_crdt(4);
    let v_mid = {
        let mut engine = crdt.lock().expect("crdt lock");
        engine
            .upsert("orders", "o1", &[("qty", LoroValue::I64(1))])
            .expect("o1");
        let v_mid = engine
            .state("orders")
            .expect("orders")
            .oplog_version_vector();
        engine
            .upsert("orders", "o1", &[("qty", LoroValue::I64(2))])
            .expect("o1 update");
        engine
            .upsert(
                "users",
                "u1",
                &[("name", LoroValue::String("alice".into()))],
            )
            .expect("u1");
        v_mid
    };

    // 1. compact_at_version
    let pin1 = capture_unpinned(&snapshots, 1);
    let cell_orders_1 = Arc::clone(pin1.crdt().unwrap().state("orders").unwrap());
    let cell_users_1 = Arc::clone(pin1.crdt().unwrap().state("users").unwrap());
    crdt.lock()
        .unwrap()
        .compact_at_version("orders", &v_mid)
        .expect("compact_at_version");
    assert_eq!(
        cell_orders_1.read_field("orders", "o1", "qty"),
        Some(LoroValue::I64(2))
    );
    assert!(matches!(
        pin1.check_collection("orders"),
        Err(LiteError::SnapshotInvalidated { ref collection }) if collection == "orders"
    ));
    // Uncompacted sibling collection stays valid under `pin1`.
    assert!(pin1.check_collection("users").is_ok());
    assert_eq!(
        cell_users_1.read_field("users", "u1", "name"),
        Some(LoroValue::String("alice".into()))
    );

    // 2. forget_collection
    let pin2 = capture_unpinned(&snapshots, 2);
    let cell_users_2 = Arc::clone(pin2.crdt().unwrap().state("users").unwrap());
    crdt.lock()
        .unwrap()
        .forget_collection("users")
        .expect("forget_collection");
    assert_eq!(
        cell_users_2.read_field("users", "u1", "name"),
        Some(LoroValue::String("alice".into()))
    );
    assert!(matches!(
        pin2.check_collection("users"),
        Err(LiteError::SnapshotInvalidated { ref collection }) if collection == "users"
    ));
    assert!(pin2.check_collection("orders").is_ok());
    assert!(!crdt_view(&crdt).unwrap().exists("users", "u1"));

    // 3. rotate_peer_id
    let pin3 = capture_unpinned(&snapshots, 3);
    let cell_orders_3 = Arc::clone(pin3.crdt().unwrap().state("orders").unwrap());
    let old_peer = cell_orders_3.peer_id();
    crdt.lock().unwrap().rotate_peer_id(77).expect("rotate");
    assert_eq!(cell_orders_3.peer_id(), old_peer);
    assert_eq!(
        cell_orders_3.read_field("orders", "o1", "qty"),
        Some(LoroValue::I64(2))
    );
    assert!(matches!(
        pin3.check_collection("orders"),
        Err(LiteError::SnapshotInvalidated { ref collection }) if collection == "orders"
    ));
    assert_eq!(
        crdt.lock().unwrap().state_peer_id("orders"),
        Some(CrdtEngine::collection_peer_id(77, "orders"))
    );
}

#[tokio::test]
async fn nodedb_snapshot_isolates_crdt_reads_and_invalidates_on_structural_rewrites() {
    let db = open_test_db().await;
    db.execute_sql("CREATE COLLECTION docs", &[])
        .await
        .expect("create docs");

    let mut d1 = Document::new("d1");
    d1.set("title", Value::String("initial".into()));
    db.document_put("docs", d1).await.expect("put d1");

    let mut d2 = Document::new("d2");
    d2.set("title", Value::String("kept-at-pin".into()));
    db.document_put("docs", d2).await.expect("put d2");

    let pin = SharedPin::new(
        db.storage
            .begin_snapshot_read(&db.fts_state.commits.snapshots)
            .await
            .expect("begin snapshot read"),
    );

    // Prepare a remote delta from an external peer and apply local + remote writes after capture.
    let mut remote = CrdtEngine::new(42).expect("remote");
    remote
        .upsert(
            "docs",
            "d4",
            &[("title", LoroValue::String("remote".into()))],
        )
        .expect("remote upsert");
    let remote_snapshot = remote.export_snapshot("docs").expect("export");

    let mut d1_updated = Document::new("d1");
    d1_updated.set("title", Value::String("after-pin".into()));
    db.document_put("docs", d1_updated)
        .await
        .expect("update d1");
    db.document_delete("docs", "d2").await.expect("delete d2");
    let mut d3 = Document::new("d3");
    d3.set("title", Value::String("created-after-pin".into()));
    db.document_put("docs", d3).await.expect("put d3");
    db.import_remote_deltas("docs", &remote_snapshot, &[])
        .await
        .expect("import remote deltas");

    with_snapshot_scope(SharedPin::clone(&pin), async {
        let got_d1 = db
            .document_get("docs", "d1")
            .await
            .expect("get d1")
            .expect("d1 exists at pin");
        assert_eq!(got_d1.get("title"), Some(&Value::String("initial".into())));
        let got_d2 = db
            .document_get("docs", "d2")
            .await
            .expect("get d2")
            .expect("d2 exists at pin");
        assert_eq!(
            got_d2.get("title"),
            Some(&Value::String("kept-at-pin".into()))
        );
        assert!(
            db.document_get("docs", "d3")
                .await
                .expect("get d3")
                .is_none()
        );
        assert!(
            db.document_get("docs", "d4")
                .await
                .expect("get d4")
                .is_none()
        );

        let sql_res = db
            .execute_sql("SELECT id FROM docs ORDER BY id", &[])
            .await
            .expect("sql scan at pin");
        assert_eq!(
            sql_res.rows,
            vec![
                vec![Value::String("d1".into())],
                vec![Value::String("d2".into())],
            ]
        );
    })
    .await;

    // Outside the scope, all post-capture writes are visible.
    let latest_d1 = db
        .document_get("docs", "d1")
        .await
        .expect("latest d1")
        .expect("d1");
    assert_eq!(
        latest_d1.get("title"),
        Some(&Value::String("after-pin".into()))
    );
    assert!(
        db.document_get("docs", "d2")
            .await
            .expect("latest d2")
            .is_none()
    );
    assert!(
        db.document_get("docs", "d3")
            .await
            .expect("latest d3")
            .is_some()
    );
    assert!(
        db.document_get("docs", "d4")
            .await
            .expect("latest d4")
            .is_some()
    );

    // Structural CRDT mutation (`rotate_peer_id`) invalidates the earlier pin.
    db.rotate_peer_id().await.expect("rotate_peer_id");
    with_snapshot_scope(pin, async {
        let err = db
            .document_get("docs", "d1")
            .await
            .expect_err("rotated collection must invalidate pin");
        assert_eq!(err.code(), ErrorCode::WRITE_CONFLICT);

        let sql_err = db
            .execute_sql("SELECT id FROM docs", &[])
            .await
            .expect_err("sql read must see WRITE_CONFLICT");
        assert_eq!(sql_err.code(), ErrorCode::WRITE_CONFLICT);
    })
    .await;

    db.shutdown().await;
}
