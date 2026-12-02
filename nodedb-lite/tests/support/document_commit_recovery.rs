// SPDX-License-Identifier: Apache-2.0

use super::*;
use nodedb_lite::{Encryption, PagedbStorageDefault};

async fn open_durable(
    directory: &std::path::Path,
    mode: Arc<HistoryFaultControl>,
) -> Arc<NodeDbLite<HistoryFaultStorage<PagedbStorageDefault>>> {
    let inner = PagedbStorageDefault::open(directory, Encryption::Plaintext)
        .await
        .expect("storage");
    NodeDbLite::open_with_config(
        HistoryFaultStorage { inner, mode },
        LiteConfig {
            auto_flush_ms: 0,
            sync_enabled: true,
            ..LiteConfig::default()
        },
    )
    .await
    .expect("open")
}

async fn assert_recovered(
    db: &NodeDbLite<HistoryFaultStorage<PagedbStorageDefault>>,
    inserted: i64,
    before: &[(u64, Vec<u8>)],
) {
    assert_eq!(
        column(&sql(db, "SELECT v FROM docs").await, "v"),
        vec![&text("changed")]
    );
    assert_eq!(
        column(
            &sql(
                db,
                &format!("SELECT v FROM docs AS OF SYSTEM TIME {inserted}")
            )
            .await,
            "v"
        ),
        vec![&text("original")]
    );
    assert_eq!(
        column(
            &sql(db, "SELECT v FROM docs AS OF SYSTEM TIME NULL").await,
            "v"
        ),
        vec![&text("original"), &text("changed")]
    );
    let document = db
        .document_get("docs", "d1")
        .await
        .expect("get")
        .expect("document");
    assert_eq!(document.fields.get("v"), Some(&text("changed")));
    let pending: Vec<_> = db
        .pending_crdt_deltas()
        .expect("pending")
        .into_iter()
        .map(|delta| (delta.mutation_id, delta.delta_bytes))
        .collect();
    assert_eq!(pending.len(), before.len() + 1);
    assert_eq!(&pending[..before.len()], before);
    let mut peer = nodedb_lite::engine::crdt::CrdtEngine::new(987).expect("peer");
    for (_, delta) in &pending {
        crate::common::crdt_unit::import_remote(&mut peer, "docs", delta);
    }
    let Some(loro::LoroValue::Map(row)) = peer.read_document("docs", "d1") else {
        panic!("peer row")
    };
    assert_eq!(
        row.get("v"),
        Some(&loro::LoroValue::String("changed".into()))
    );
    let found = db
        .text_search(
            "docs",
            "",
            "changed",
            10,
            nodedb_types::text_search::TextSearchParams::default(),
            None,
        )
        .await
        .expect("current text");
    assert_eq!(found.len(), 1);
    let stale = db
        .text_search(
            "docs",
            "",
            "original",
            10,
            nodedb_types::text_search::TextSearchParams::default(),
            None,
        )
        .await
        .expect("old text");
    assert!(stale.is_empty());
    let historical_text = sql(
        db,
        &format!(
            "SELECT id FROM docs WHERE text_match(v, 'original') AS OF SYSTEM TIME {inserted}"
        ),
    )
    .await;
    assert_eq!(column(&historical_text, "id"), vec![&text("d1")]);
    let absent_text = sql(
        db,
        &format!("SELECT id FROM docs WHERE text_match(v, 'changed') AS OF SYSTEM TIME {inserted}"),
    )
    .await;
    assert!(absent_text.rows.is_empty());
}

#[tokio::test]
async fn shutdown_drains_cancelled_storage_handoff_before_durable_reopen() {
    let directory = tempfile::tempdir().expect("directory");
    let mode = Arc::new(HistoryFaultControl::default());
    let db = open_durable(directory.path(), mode.clone()).await;
    sql(&db, "CREATE COLLECTION docs WITH (bitemporal=true)").await;
    sql(&db, "INSERT INTO docs (id, v) VALUES ('d1', 'original')").await;
    let inserted = cut().await;
    let before: Vec<_> = db
        .pending_crdt_deltas()
        .expect("pending")
        .into_iter()
        .map(|delta| (delta.mutation_id, delta.delta_bytes))
        .collect();
    mode.store(2, Ordering::SeqCst);
    let mut writer = Box::pin(db.execute_sql("UPDATE docs SET v = 'changed' WHERE id = 'd1'", &[]));
    tokio::select! {
        _ = mode.entered() => {}
        result = &mut writer => panic!("handoff completed before pause: {result:?}"),
    }
    drop(writer);
    let mut shutdown = Box::pin(db.shutdown());
    let waiting = tokio::time::timeout(Duration::from_millis(20), &mut shutdown)
        .await
        .is_err();
    mode.resume();
    assert!(waiting, "shutdown waits for owned storage completion");
    tokio::time::timeout(Duration::from_secs(5), shutdown)
        .await
        .expect("shutdown drains");
    drop(db);
    let db = open_durable(directory.path(), mode).await;
    assert_recovered(&db, inserted, &before).await;
    db.shutdown().await;
}

#[tokio::test]
async fn unresolved_receipt_shutdown_preserves_the_committed_source_and_outbox_for_reopen() {
    for fault in [5, 6] {
        let directory = tempfile::tempdir().expect("directory");
        let mode = Arc::new(HistoryFaultControl::default());
        let db = open_durable(directory.path(), mode.clone()).await;
        sql(&db, "CREATE COLLECTION docs WITH (bitemporal=true)").await;
        sql(&db, "INSERT INTO docs (id, v) VALUES ('d1', 'original')").await;
        let inserted = cut().await;
        let before: Vec<_> = db
            .pending_crdt_deltas()
            .expect("pending")
            .into_iter()
            .map(|delta| (delta.mutation_id, delta.delta_bytes))
            .collect();
        mode.store(fault, Ordering::SeqCst);
        let error = db
            .execute_sql("UPDATE docs SET v = 'changed' WHERE id = 'd1'", &[])
            .await
            .expect_err("unresolved receipt");
        assert_eq!(
            error.code(),
            nodedb_types::error::ErrorCode::STORAGE,
            "{error}"
        );
        mode.store(0, Ordering::SeqCst);
        assert!(db.flush().await.is_err());
        tokio::time::timeout(Duration::from_secs(5), db.shutdown())
            .await
            .expect("shutdown releases retained candidate");
        drop(db);
        let db = open_durable(directory.path(), mode).await;
        assert_recovered(&db, inserted, &before).await;
        db.shutdown().await;
    }
}

#[tokio::test]
async fn dropping_a_fenced_handle_releases_storage_for_reopen_without_shutdown() {
    for fault in [5, 6] {
        let directory = tempfile::tempdir().expect("directory");
        let mode = Arc::new(HistoryFaultControl::default());
        let db = open_durable(directory.path(), mode.clone()).await;
        sql(&db, "CREATE COLLECTION docs WITH (bitemporal=true)").await;
        sql(&db, "INSERT INTO docs (id, v) VALUES ('d1', 'original')").await;
        let inserted = cut().await;
        let before: Vec<_> = db
            .pending_crdt_deltas()
            .expect("pending")
            .into_iter()
            .map(|delta| (delta.mutation_id, delta.delta_bytes))
            .collect();
        mode.store(fault, Ordering::SeqCst);
        let error = db
            .execute_sql("UPDATE docs SET v = 'changed' WHERE id = 'd1'", &[])
            .await
            .expect_err("unresolved receipt");
        assert_eq!(
            error.code(),
            nodedb_types::error::ErrorCode::STORAGE,
            "{error}"
        );
        mode.store(0, Ordering::SeqCst);
        drop(db);
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        let inner = loop {
            match PagedbStorageDefault::open(directory.path(), Encryption::Plaintext).await {
                Ok(storage) => break storage,
                Err(error) => {
                    assert!(
                        tokio::time::Instant::now() < deadline,
                        "retained storage remains locked after drop: {error}"
                    );
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
            }
        };
        let db = NodeDbLite::open_with_config(
            HistoryFaultStorage { inner, mode },
            LiteConfig {
                auto_flush_ms: 0,
                sync_enabled: true,
                ..LiteConfig::default()
            },
        )
        .await
        .expect("reopen after drop");
        assert_recovered(&db, inserted, &before).await;
        db.shutdown().await;
    }
}

#[path = "document_sparse_commit.rs"]
mod sparse;
