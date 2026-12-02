// SPDX-License-Identifier: Apache-2.0

use super::*;

pub(super) fn pending<S: StorageEngine>(db: &NodeDbLite<S>) -> Vec<(u64, Vec<u8>)> {
    db.pending_crdt_deltas()
        .expect("pending")
        .into_iter()
        .map(|delta| (delta.mutation_id, delta.delta_bytes))
        .collect()
}

#[tokio::test]
async fn cancelled_handoff_finishes_before_the_next_writer_and_publishes_one_version() {
    for route in [Route::Direct, Route::Physical] {
        let (db, mode) = fault_db().await;
        let engine = &db.query_engine;
        let history = versions(engine).await;
        let before = pending(&db);
        mode.store(2, Ordering::SeqCst);
        let mut candidate = Box::pin(write(
            engine,
            route,
            "d1",
            Some((r#"{"v":"changed"}"#, true)),
        ));
        tokio::select! {
            _ = mode.entered() => {}
            result = &mut candidate => panic!("handoff completed before pause: {result:?}"),
        }
        assert_eq!(versions(engine).await, history);
        assert_eq!(pending(&db), before);
        assert_restored(&db);
        drop(candidate);
        let mut next = Box::pin(write(engine, route, "fresh", None));
        let blocked = tokio::time::timeout(Duration::from_millis(20), &mut next)
            .await
            .is_err();
        mode.resume();
        assert!(blocked, "next writer waits for owned publication");
        tokio::time::timeout(Duration::from_secs(5), next)
            .await
            .expect("owned publication completes")
            .expect("next writer");
        let committed = versions(engine).await;
        assert_eq!(committed.len(), history.len() + 1);
        assert_eq!(&committed[..history.len()], history);
        assert_eq!(pending(&db).len(), before.len() + 1);
        assert_eq!(
            engine
                .crdt
                .lock()
                .expect("crdt")
                .read_field("docs", "d1", "v"),
            Some(LoroValue::String("changed".into()))
        );
        assert_text(engine, history[0].0, "original", true);
        assert_text(engine, committed[1].0, "original", false);
        assert_text(engine, committed[1].0, "changed", true);
        let mut peer = crate::engine::crdt::CrdtEngine::new(987).expect("peer");
        for delta in db.pending_crdt_deltas().expect("pending") {
            peer.import_remote(&delta.collection, &delta.delta_bytes)
                .expect("replay");
        }
        assert_eq!(
            peer.read_document("docs", "d1"),
            engine
                .crdt
                .lock()
                .expect("crdt")
                .read_document("docs", "d1")
        );
        db.shutdown().await;
    }
}

#[tokio::test]
async fn committed_batch_response_errors_publish_from_the_receipt_once() {
    for route in [Route::Direct, Route::Physical] {
        let (db, mode) = fault_db().await;
        let before = pending(&db);
        let batches = mode.batches();
        mode.store(3, Ordering::SeqCst);
        let result = write(
            &db.query_engine,
            route,
            "d1",
            Some((r#"{"v":"changed"}"#, true)),
        )
        .await
        .expect("receipt establishes committed outcome");
        assert_eq!(result.rows_affected, 1);
        mode.store(0, Ordering::SeqCst);
        assert_eq!(mode.batches(), batches + 1);
        assert_eq!(pending(&db).len(), before.len() + 1);
        let history = versions(&db.query_engine).await;
        assert_eq!(history.len(), 2);
        assert_text(&db.query_engine, history[0].0, "original", true);
        assert_text(&db.query_engine, history[1].0, "changed", true);
        assert_eq!(
            db.execute_sql("SELECT v FROM docs", &[])
                .await
                .expect("current")
                .rows,
            vec![vec![Value::String("changed".into())]]
        );
        db.shutdown().await;
    }
}

#[tokio::test]
async fn unresolved_receipts_fence_cached_reads_writes_and_flush_without_overwriting_durable_state()
{
    for fault in [5, 6] {
        let (db, mode) = fault_db().await;
        mode.store(fault, Ordering::SeqCst);
        let error = write(
            &db.query_engine,
            Route::Direct,
            "d1",
            Some((r#"{"v":"changed"}"#, true)),
        )
        .await
        .expect_err("unresolved receipt");
        assert!(matches!(error, LiteError::Storage { .. }), "{error}");
        assert!(
            error.to_string().contains("source commit receipt"),
            "{error}"
        );
        mode.store(0, Ordering::SeqCst);
        let durable = db
            .query_engine
            .storage
            .scan_prefix(Namespace::Crdt, b"")
            .await
            .expect("durable CRDT");
        let history = versions(&db.query_engine).await;
        assert_eq!(history.len(), 2);
        for query in [
            "SELECT v FROM docs",
            "UPDATE docs SET v = 'later' WHERE id = 'd1'",
        ] {
            let error = db
                .query_engine
                .execute_sql(query)
                .await
                .expect_err("fenced handle");
            assert!(matches!(error, LiteError::Storage { .. }), "{error}");
        }
        assert_eq!(
            db.document_get("docs", "d1")
                .await
                .expect_err("fenced API read")
                .code(),
            nodedb_types::error::ErrorCode::STORAGE
        );
        assert_eq!(
            db.flush().await.expect_err("fenced flush").code(),
            nodedb_types::error::ErrorCode::STORAGE
        );
        assert_eq!(
            db.query_engine
                .storage
                .scan_prefix(Namespace::Crdt, b"")
                .await
                .expect("durable CRDT"),
            durable
        );
        assert_eq!(versions(&db.query_engine).await, history);
        tokio::time::timeout(Duration::from_secs(5), db.shutdown())
            .await
            .expect("fenced shutdown drains retained candidate");
    }
}

#[tokio::test]
async fn queued_writers_receive_the_receipt_fence_without_waiting_for_shutdown() {
    let (db, mode) = fault_db().await;
    mode.store(9, Ordering::SeqCst);
    let mut first = Box::pin(write(
        &db.query_engine,
        Route::Direct,
        "d1",
        Some((r#"{"v":"changed"}"#, true)),
    ));
    tokio::select! {
        _ = mode.entered() => {}
        result = &mut first => panic!("handoff completed before pause: {result:?}"),
    }
    let mut next = Box::pin(write(
        &db.query_engine,
        Route::Physical,
        "fresh",
        Some((r#"{"v":"later"}"#, false)),
    ));
    let blocked = tokio::time::timeout(Duration::from_millis(20), &mut next)
        .await
        .is_err();
    mode.resume();
    assert!(blocked);
    assert!(matches!(
        first.await.expect_err("unresolved receipt"),
        LiteError::Storage { .. }
    ));
    let error = tokio::time::timeout(Duration::from_secs(5), next)
        .await
        .expect("queued writer wakes at fence")
        .expect_err("fenced admission");
    assert!(matches!(error, LiteError::Storage { .. }), "{error}");
    mode.store(0, Ordering::SeqCst);
    assert!(
        !db.query_engine
            .crdt
            .lock()
            .expect("crdt")
            .exists("docs", "fresh")
    );
    tokio::time::timeout(Duration::from_secs(5), db.shutdown())
        .await
        .expect("fenced shutdown");
}

#[tokio::test]
async fn doc_upsert_infers_any_fields_and_bumps_descriptor_version() {
    let engine = crate::query::engine::test_engine().await;
    engine
        .execute_sql("CREATE COLLECTION docs WITH (crdt=true)")
        .await
        .expect("create");
    write(
        &engine,
        Route::Direct,
        "d1",
        Some((r#"{"tag":"alpha"}"#, false)),
    )
    .await
    .expect("upsert 1");
    let raw = engine
        .storage
        .get(Namespace::Meta, b"collection:docs")
        .await
        .expect("meta read")
        .expect("meta bytes");
    let meta: crate::nodedb::CollectionMeta = sonic_rs::from_slice(&raw).expect("decode meta");
    assert_eq!(meta.fields, vec![("tag".to_owned(), "any".to_owned())]);
    assert_eq!(meta.descriptor_version, 2);

    // Repeat write with existing field does not bump descriptor_version.
    write(
        &engine,
        Route::Physical,
        "d1",
        Some((r#"{"tag":"beta"}"#, true)),
    )
    .await
    .expect("upsert 2");
    let raw2 = engine
        .storage
        .get(Namespace::Meta, b"collection:docs")
        .await
        .expect("meta read")
        .expect("meta bytes");
    let meta2: crate::nodedb::CollectionMeta = sonic_rs::from_slice(&raw2).expect("decode meta");
    assert_eq!(meta2.descriptor_version, 2);
}
