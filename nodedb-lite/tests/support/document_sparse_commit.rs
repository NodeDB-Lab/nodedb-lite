// SPDX-License-Identifier: Apache-2.0

use super::*;

fn sparse_document(weight: u8) -> Document {
    let mut document = Document::new("d1");
    document.set("v", text("original"));
    let literal = if weight == 1 {
        "{1: 1.0, 2: 2.0}"
    } else {
        "{1: 5.0}"
    };
    document.set("terms", text(literal));
    document
}

async fn seed_manual<S: StorageEngine>(db: &NodeDbLite<S>) {
    db.sparse_insert("docs", "terms", "manual", &[(9, 3.0)])
        .await
        .expect("manual document");
    db.sparse_insert("manual_collection", "vector", "other", &[(9, 7.0)])
        .await
        .expect("manual collection");
}

async fn assert_manual<S: StorageEngine>(db: &NodeDbLite<S>) {
    assert_eq!(
        db.sparse_search("docs", "terms", &[(9, 1.0)], 10)
            .await
            .expect("manual document"),
        vec![("manual".into(), 3.0)]
    );
    assert_eq!(
        db.sparse_search("manual_collection", "vector", &[(9, 1.0)], 10)
            .await
            .expect("manual collection"),
        vec![("other".into(), 7.0)]
    );
}

async fn assert_source_sparse<S: StorageEngine>(db: &NodeDbLite<S>, weight: Option<u8>) {
    let expected = weight
        .map(|weight| vec![("d1".into(), f32::from(weight))])
        .unwrap_or_default();
    assert_eq!(
        db.sparse_search("docs", "terms", &[(1, 1.0)], 10)
            .await
            .expect("source dimension"),
        expected
    );
    let old_dimension = if weight == Some(1) {
        vec![("d1".into(), 2.0)]
    } else {
        Vec::new()
    };
    assert_eq!(
        db.sparse_search("docs", "terms", &[(2, 1.0)], 10)
            .await
            .expect("removed dimension"),
        old_dimension
    );
    assert_manual(db).await;
}

async fn sparse_fault_db() -> (
    Arc<NodeDbLite<HistoryFaultStorage>>,
    Arc<HistoryFaultControl>,
) {
    let (db, mode) = fault_db().await;
    db.document_put("docs", sparse_document(1))
        .await
        .expect("initial sparse document");
    seed_manual(&db).await;
    assert_source_sparse(&db, Some(1)).await;
    (db, mode)
}

async fn cancel_after_handoff<S, F>(
    db: &NodeDbLite<S>,
    mode: &HistoryFaultControl,
    candidate: F,
    before: Option<u8>,
) where
    S: StorageEngine,
    F: std::future::Future<Output = nodedb_client::NodeDbResult<()>>,
{
    let batches = mode.batches();
    mode.store(2, Ordering::SeqCst);
    let mut candidate = Box::pin(candidate);
    tokio::select! {
        _ = mode.entered() => {}
        result = &mut candidate => panic!("source batch completed before pause: {result:?}"),
    }
    assert_eq!(mode.batches(), batches + 1);
    assert_source_sparse(db, before).await;
    drop(candidate);
    mode.resume();
    tokio::time::timeout(
        Duration::from_secs(5),
        db.document_put("docs", Document::new("barrier")),
    )
    .await
    .expect("owned commit releases next writer")
    .expect("publication barrier");
    assert_eq!(mode.batches(), batches + 2);
}

#[tokio::test]
async fn cancelled_document_put_and_delete_publish_sparse_state_after_owned_handoff() {
    let (db, mode) = sparse_fault_db().await;
    cancel_after_handoff(
        &db,
        &mode,
        db.document_put("docs", sparse_document(5)),
        Some(1),
    )
    .await;
    assert_source_sparse(&db, Some(5)).await;
    assert_eq!(
        db.document_get("docs", "d1")
            .await
            .expect("source")
            .expect("document")
            .fields["terms"],
        text("{1: 5.0}")
    );
    cancel_after_handoff(&db, &mode, db.document_delete("docs", "d1"), Some(5)).await;
    assert_source_sparse(&db, None).await;
    assert!(
        db.document_get("docs", "d1")
            .await
            .expect("source")
            .is_none()
    );
    db.shutdown().await;
}

#[tokio::test]
async fn definite_batch_errors_preserve_sparse_state_and_receipts_publish_committed_state() {
    for fault in [1, 3] {
        let (db, mode) = sparse_fault_db().await;
        mode.store(fault, Ordering::SeqCst);
        let put = db.document_put("docs", sparse_document(5)).await;
        if fault == 1 {
            assert_eq!(
                put.expect_err("definite batch error").code(),
                nodedb_types::error::ErrorCode::STORAGE
            );
        } else {
            put.expect("committed receipt");
        }
        mode.store(0, Ordering::SeqCst);
        assert_source_sparse(&db, Some(if fault == 1 { 1 } else { 5 })).await;
        mode.store(fault, Ordering::SeqCst);
        let deletion = db.document_delete("docs", "d1").await;
        if fault == 1 {
            assert_eq!(
                deletion.expect_err("definite delete batch error").code(),
                nodedb_types::error::ErrorCode::STORAGE
            );
        } else {
            deletion.expect("committed delete receipt");
        }
        mode.store(0, Ordering::SeqCst);
        assert_source_sparse(&db, if fault == 1 { Some(1) } else { None }).await;
        assert_eq!(
            db.document_get("docs", "d1")
                .await
                .expect("source")
                .is_some(),
            fault == 1
        );
        db.shutdown().await;
    }
}

#[tokio::test]
async fn source_delete_replaces_flushed_sparse_checkpoint_without_another_flush() {
    for fault in [0, 2, 3] {
        let directory = tempfile::tempdir().expect("directory");
        let mode = Arc::new(HistoryFaultControl::default());
        let db = open_durable(directory.path(), mode.clone()).await;
        sql(&db, "CREATE COLLECTION docs WITH (bitemporal=true)").await;
        db.document_put("docs", sparse_document(1))
            .await
            .expect("initial source");
        seed_manual(&db).await;
        db.flush().await.expect("old sparse checkpoint");
        assert_source_sparse(&db, Some(1)).await;
        if fault == 2 {
            cancel_after_handoff(&db, &mode, db.document_delete("docs", "d1"), Some(1)).await;
        } else {
            mode.store(fault, Ordering::SeqCst);
            db.document_delete("docs", "d1")
                .await
                .expect("durable source delete");
            mode.store(0, Ordering::SeqCst);
        }
        assert_source_sparse(&db, None).await;
        db.shutdown().await;
        drop(db);
        let db = open_durable(directory.path(), mode).await;
        assert!(
            db.document_get("docs", "d1")
                .await
                .expect("deleted source")
                .is_none()
        );
        assert_source_sparse(&db, None).await;
        let history = sql(
            &db,
            "SELECT terms FROM docs WHERE id = 'd1' AS OF SYSTEM TIME NULL",
        )
        .await;
        assert_eq!(
            column(&history, "terms"),
            vec![&text("{1: 1.0, 2: 2.0}"), &text("{1: 1.0, 2: 2.0}")]
        );
        db.shutdown().await;
    }
}

#[tokio::test]
async fn unresolved_source_receipts_fence_public_sparse_search() {
    for fault in [5, 6] {
        let (db, mode) = sparse_fault_db().await;
        mode.store(fault, Ordering::SeqCst);
        db.document_put("docs", sparse_document(5))
            .await
            .expect_err("unresolved source receipt");
        mode.store(0, Ordering::SeqCst);
        for (collection, field, dimension) in
            [("docs", "terms", 1), ("manual_collection", "vector", 9)]
        {
            let error = db
                .sparse_search(collection, field, &[(dimension, 1.0)], 10)
                .await
                .expect_err("fenced sparse search");
            assert_eq!(error.code(), nodedb_types::error::ErrorCode::STORAGE);
            assert!(
                error.to_string().contains("source commit receipt"),
                "{error}"
            );
        }
        tokio::time::timeout(Duration::from_secs(5), db.shutdown())
            .await
            .expect("fenced shutdown");
    }
}
