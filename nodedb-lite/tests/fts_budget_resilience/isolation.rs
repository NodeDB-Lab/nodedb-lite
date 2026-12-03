// SPDX-License-Identifier: Apache-2.0

use nodedb_client::{NodeDb, NodeDbGraph};
use nodedb_lite::nodedb::OverallStatus;
use nodedb_lite::{EngineId, LiteConfig, PressureLevel};
use nodedb_types::id::NodeId;

use super::support::{
    assert_fts_suspended_error, doc_with, mem_config, open_mem, scope_mem, search_hits,
    suspend_big_collection,
};

#[tokio::test]
async fn default_config_indexes_thousand_small_text_documents_healthily() {
    let cfg = LiteConfig {
        auto_flush_ms: 0,
        sync_enabled: false,
        ..LiteConfig::default()
    };
    let db = open_mem(cfg).await;
    db.execute_sql("CREATE COLLECTION docs", &[])
        .await
        .expect("create collection");

    for i in 0..500 {
        let d = doc_with(
            &format!("api_{i}"),
            &[
                ("title", &format!("document title {i}")),
                ("body", &format!("commonword apiitem{i} indexing works")),
            ],
        );
        db.document_put("docs", d).await.expect("api put");
    }
    for i in 0..500 {
        let sql = format!(
            "INSERT INTO docs (id, title, body) VALUES ('sql_{i}', 'sql title {i}', 'commonword sqlitem{i} searching works')"
        );
        db.execute_sql(&sql, &[]).await.expect("sql insert");
    }

    assert_eq!(
        search_hits(&db, "docs", "", "apiitem499")
            .await
            .expect("api text search"),
        ["api_499"]
    );
    assert_eq!(
        search_hits(&db, "docs", "", "sqlitem499")
            .await
            .expect("sql text search"),
        ["sql_499"]
    );

    let h = db.health();
    assert_eq!(h.status, OverallStatus::Healthy);
    assert_eq!(h.engines.text_suspended_count, 0);
    assert_eq!(h.engines.text_stale_count, 0);
    assert!(h.engines.fts_degraded_collections.is_empty());
    assert_eq!(h.memory.engines.fts.budget_bytes, 8 * 1024 * 1024);
}

#[tokio::test]
async fn fts_exhaustion_isolates_other_engines_and_skips_hnsw_eviction() {
    let db = open_mem(mem_config(4 * 1024 * 1024, 1, false)).await;
    db.vector_insert("vecs", "v1", &[1.0, 0.0, 0.0], None)
        .await
        .expect("initial vector");

    let fts_budget = db.health().memory.engines.fts.budget_bytes;
    let _hold_fts = scope_mem(&db, EngineId::Fts)
        .reserve((fts_budget * 97) / 100)
        .expect("push FTS to Emergency");
    assert_eq!(
        db.governor().engine_pressure(EngineId::Fts),
        PressureLevel::Emergency
    );

    db.document_put("docs", doc_with("d1", &[("body", "hello world")]))
        .await
        .expect("document_put under FTS Emergency");
    db.kv_put("kv", "k1", b"val1")
        .await
        .expect("kv_put under FTS Emergency");
    db.vector_insert("vecs", "v2", &[0.0, 1.0, 0.0], None)
        .await
        .expect("vector_insert under FTS Emergency");
    db.graph_insert_edge(
        "g",
        &NodeId::from_validated("n1".into()),
        &NodeId::from_validated("n2".into()),
        "LINK",
        None,
    )
    .await
    .expect("graph_insert_edge under FTS Emergency");
    db.execute_sql("CREATE COLLECTION sql_docs", &[])
        .await
        .expect("create sql_docs");
    db.execute_sql(
        "INSERT INTO sql_docs (id, body) VALUES ('s1', 'sql survives fts pressure')",
        &[],
    )
    .await
    .expect("sql insert under FTS Emergency");

    let evicted = db.check_and_evict().await.expect("check_and_evict");
    assert_eq!(evicted, 0, "FTS Emergency must not evict HNSW indexes");
    let h = db.health();
    assert_eq!(h.engines.hnsw_collection_count, 1);
    assert_eq!(h.status, OverallStatus::Degraded);
}

#[tokio::test]
async fn graceful_suspension_keeps_healthy_collections_searchable_and_reports_degraded() {
    let db = open_mem(mem_config(2 * 1024 * 1024, 1, false)).await;
    db.document_put("small", doc_with("s1", &[("body", "smalltoken alpha")]))
        .await
        .expect("small put");
    db.execute_sql("CREATE COLLECTION big", &[])
        .await
        .expect("create big");

    let _ = suspend_big_collection(&db).await;
    db.execute_sql(
        "INSERT INTO big (id, body) VALUES ('b_sql', 'aftersuspendrow')",
        &[],
    )
    .await
    .expect("sql insert into suspended big");

    assert!(
        db.document_get("big", "b0")
            .await
            .expect("get b0")
            .is_some()
    );
    assert!(
        db.document_get("big", "b_sql")
            .await
            .expect("get b_sql")
            .is_some()
    );

    assert_eq!(
        search_hits(&db, "small", "", "smalltoken")
            .await
            .expect("small works"),
        ["s1"]
    );

    let big_err = search_hits(&db, "big", "", "titlemarker")
        .await
        .expect_err("search on suspended collection must fail");
    assert_fts_suspended_error(&big_err);

    // Search inside a SQL transaction block with staged writes also returns explicit error.
    let mut session = db.session();
    session.execute_sql("BEGIN", &[]).await.expect("BEGIN");
    session
        .execute_sql(
            "INSERT INTO big (id, body) VALUES ('b_txn', 'stagedword')",
            &[],
        )
        .await
        .expect("staged insert in txn");
    let txn_err = session
        .execute_sql(
            "SELECT id FROM big WHERE text_match(body, 'stagedword')",
            &[],
        )
        .await
        .expect_err("txn text_match on suspended collection must fail");
    assert_fts_suspended_error(&txn_err);
    session
        .execute_sql("ROLLBACK", &[])
        .await
        .expect("ROLLBACK");

    let h = db.health();
    assert_eq!(h.status, OverallStatus::Degraded);
    assert_eq!(h.engines.text_suspended_count, 1);
    assert_eq!(h.engines.text_stale_count, 0);
    assert_eq!(h.engines.fts_degraded_collections, vec!["big".to_owned()]);
}

#[tokio::test]
async fn primary_engine_emergency_reports_unhealthy_and_rejects_vector_only() {
    let db = open_mem(mem_config(4 * 1024 * 1024, 8, false)).await;
    let vector_limit = db.health().memory.engines.hnsw.budget_bytes;
    let _hold_vector = scope_mem(&db, EngineId::Vector)
        .reserve((vector_limit * 97) / 100)
        .expect("push Vector to Emergency");

    let h = db.health();
    assert_eq!(h.status, OverallStatus::Unhealthy);

    let err = db
        .vector_insert("vecs", "v1", &[1.0, 0.0, 0.0], None)
        .await
        .expect_err("vector write must reject under Vector Emergency");
    assert!(
        err.to_string().contains("Emergency pressure"),
        "expected Emergency pressure rejection, got: {err}"
    );

    db.document_put("docs", doc_with("d1", &[("body", "still allowed")]))
        .await
        .expect("document_put unaffected by Vector Emergency");
    db.kv_put("kv", "k1", b"ok")
        .await
        .expect("kv_put unaffected by Vector Emergency");
}
