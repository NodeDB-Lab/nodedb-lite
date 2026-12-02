//! SQL regression gate.
//!
//! Every `SqlPlan` variant has at least one test that asserts the query
//! succeeds (any non-error result is acceptable — row content is verified in
//! `tests/sql_parity/`). If a future change silently breaks a variant, this
//! file will fail immediately.
//!
//! Run with:
//!   cargo nextest run -p nodedb-lite --test sql_matrix

pub mod common;

use std::sync::Arc;

use nodedb_client::NodeDb;
use nodedb_lite::{NodeDbLite, PagedbStorageMem};
use nodedb_types::document::Document;
use nodedb_types::value::Value;

// ── Setup helpers ─────────────────────────────────────────────────────────────

async fn open_db() -> Arc<NodeDbLite<PagedbStorageMem>> {
    let storage = PagedbStorageMem::open_in_memory()
        .await
        .expect("open_in_memory");
    NodeDbLite::open(storage).await.expect("NodeDbLite::open")
}

/// Seed a schemaless collection so it appears in the SQL catalog.
async fn seed(db: &Arc<NodeDbLite<PagedbStorageMem>>, collection: &str, id: &str) {
    let mut doc = Document::new(id);
    doc.set("_seed", Value::Bool(true));
    db.document_put(collection, doc)
        .await
        .unwrap_or_else(|e| panic!("seed {collection}/{id}: {e}"));
}

/// Assert the query succeeds (any `Ok` result is acceptable).
async fn assert_ok(db: &Arc<NodeDbLite<PagedbStorageMem>>, sql: &str) {
    db.execute_sql(sql, &[])
        .await
        .unwrap_or_else(|e| panic!("expected Ok for SQL: {sql:?}\n  got: {e}"));
}

// ─────────────────────────────────────────────────────────────────────────────
// SUPPORTED variants
// ─────────────────────────────────────────────────────────────────────────────

// ── ConstantResult ────────────────────────────────────────────────────────────

#[tokio::test]
async fn supported_constant_result_integer() {
    let db = open_db().await;
    let r = db
        .execute_sql("SELECT 42 AS answer", &[])
        .await
        .expect("ConstantResult must succeed");
    assert_eq!(
        r.rows.len(),
        1,
        "ConstantResult must produce exactly one row"
    );
}

#[tokio::test]
async fn supported_constant_result_string() {
    let db = open_db().await;
    let r = db
        .execute_sql("SELECT 'hello' AS greeting", &[])
        .await
        .expect("ConstantResult string must succeed");
    assert_eq!(r.rows.len(), 1);
}

// ── Scan ─────────────────────────────────────────────────────────────────────

#[tokio::test]
async fn supported_scan_plain() {
    let db = open_db().await;
    seed(&db, "scan_coll", "s1").await;
    assert_ok(&db, "SELECT id, document FROM scan_coll").await;
}

// ── PointGet ─────────────────────────────────────────────────────────────────

#[tokio::test]
async fn supported_point_get() {
    let db = open_db().await;
    seed(&db, "pg_coll", "p1").await;
    assert_ok(&db, "SELECT id FROM pg_coll WHERE id = 'p1'").await;
}

// ── Insert ────────────────────────────────────────────────────────────────────

#[tokio::test]
async fn supported_insert_single_row() {
    let db = open_db().await;
    seed(&db, "ins_coll", "existing").await;
    let r = db
        .execute_sql(
            "INSERT INTO ins_coll (id, name) VALUES ('ins1', 'Alice')",
            &[],
        )
        .await
        .expect("Insert must succeed");
    assert!(
        r.rows_affected >= 1,
        "Insert must report rows_affected >= 1"
    );
}

#[tokio::test]
async fn supported_insert_on_conflict_do_nothing() {
    let db = open_db().await;
    seed(&db, "ins_coll2", "existing").await;
    // First insert succeeds.
    db.execute_sql(
        "INSERT INTO ins_coll2 (id, name) VALUES ('dup1', 'Alice')",
        &[],
    )
    .await
    .expect("first insert");
    // Second insert with ON CONFLICT DO NOTHING must also succeed (no error).
    db.execute_sql(
        "INSERT INTO ins_coll2 (id, name) VALUES ('dup1', 'Bob') ON CONFLICT DO NOTHING",
        &[],
    )
    .await
    .expect("insert on conflict do nothing must succeed");
}

// ── Upsert ────────────────────────────────────────────────────────────────────

#[tokio::test]
async fn supported_upsert() {
    let db = open_db().await;
    seed(&db, "ups_coll", "existing").await;
    assert_ok(
        &db,
        "UPSERT INTO ups_coll (id, name) VALUES ('u1', 'Alice')",
    )
    .await;
}

// ── Update ────────────────────────────────────────────────────────────────────

#[tokio::test]
async fn supported_update_by_key() {
    let db = open_db().await;
    seed(&db, "upd_coll", "row1").await;
    assert_ok(
        &db,
        "UPDATE upd_coll SET name = 'Charlie' WHERE id = 'row1'",
    )
    .await;
}

// ── Delete ────────────────────────────────────────────────────────────────────

#[tokio::test]
async fn supported_delete_by_key() {
    let db = open_db().await;
    seed(&db, "del_coll", "d1").await;
    assert_ok(&db, "DELETE FROM del_coll WHERE id = 'd1'").await;
}

// ── Truncate ─────────────────────────────────────────────────────────────────

#[tokio::test]
async fn supported_truncate() {
    let db = open_db().await;
    seed(&db, "trunc_coll", "t1").await;
    assert_ok(&db, "TRUNCATE trunc_coll").await;
}

// ── Scan post-processing ─────────────────────────────────────────────────────

#[tokio::test]
async fn scan_order_by_sorts_rows() {
    let db = open_db().await;
    seed(&db, "ob_coll", "b").await;
    seed(&db, "ob_coll", "a").await;
    let r = db
        .execute_sql("SELECT id FROM ob_coll ORDER BY id", &[])
        .await
        .expect("ORDER BY must succeed");
    assert_eq!(r.rows.len(), 2, "ORDER BY must return all rows");
    // First row must sort before second (ascending).
    let first = r.rows[0][0].to_string();
    let second = r.rows[1][0].to_string();
    assert!(
        first <= second,
        "ORDER BY id must produce ascending order; got {first:?} before {second:?}"
    );
}

#[tokio::test]
async fn scan_limit_truncates_rows() {
    let db = open_db().await;
    for i in 0..5u32 {
        seed(&db, "lim_coll", &format!("r{i}")).await;
    }
    let r = db
        .execute_sql("SELECT id FROM lim_coll LIMIT 3", &[])
        .await
        .expect("LIMIT must succeed");
    assert_eq!(r.rows.len(), 3, "LIMIT 3 must return exactly 3 rows");
}

#[tokio::test]
async fn scan_window_function_works() {
    let db = open_db().await;
    seed(&db, "win_coll", "w1").await;
    seed(&db, "win_coll", "w2").await;
    let r = db
        .execute_sql(
            "SELECT id, ROW_NUMBER() OVER (ORDER BY id) AS rn FROM win_coll",
            &[],
        )
        .await
        .expect("window function must succeed");
    assert_eq!(r.rows.len(), 2, "window function must return all rows");
}

#[tokio::test]
async fn scan_where_predicate_is_supported() {
    let db = open_db().await;

    // Seed two rows that differ on a non-id field so WHERE has work to do.
    let mut keep = Document::new("keep");
    keep.set("tier", Value::String("gold".into()));
    db.document_put("ng_where", keep).await.expect("seed gold");
    let mut drop = Document::new("drop");
    drop.set("tier", Value::String("silver".into()));
    db.document_put("ng_where", drop)
        .await
        .expect("seed silver");

    let r = db
        .execute_sql("SELECT id FROM ng_where WHERE tier = 'gold'", &[])
        .await
        .expect("WHERE on non-id field must succeed");

    assert_eq!(
        r.rows.len(),
        1,
        "WHERE tier = 'gold' must filter out the silver row; got {} rows",
        r.rows.len()
    );
    let id = r.rows[0][0].to_string();
    assert!(
        id.contains("keep"),
        "WHERE must return only the matching row; got id={id:?}"
    );
}

// ── CTE ──────────────────────────────────────────────────────────────────────

#[tokio::test]
async fn cte_reads_materialized_named_rows() {
    let db = open_db().await;
    seed(&db, "cte_coll", "c1").await;
    let result = db
        .execute_sql(
            "WITH cte AS (SELECT id FROM cte_coll) SELECT id FROM cte",
            &[],
        )
        .await
        .expect("named CTE");
    assert_eq!(result.columns, ["id"]);
    assert_eq!(result.rows, vec![vec![Value::String("c1".into())]]);
}

// ── Vector / FTS / Spatial ────────────────────────────────────────────────────

#[tokio::test]
async fn vector_distance_sql() {
    let db = open_db().await;
    seed(&db, "ng_vec", "v1").await;
    assert_ok(
        &db,
        "SELECT id FROM ng_vec ORDER BY vector_distance(emb, '[1,0,0]') LIMIT 5",
    )
    .await;
}

#[tokio::test]
async fn fts_search_sql() {
    let db = open_db().await;
    seed(&db, "ng_fts", "f1").await;
    assert_ok(
        &db,
        "SELECT id FROM ng_fts WHERE SEARCH(content, 'hello world')",
    )
    .await;
}

// ── Index DDL ────────────────────────────────────────────────────────────────

#[tokio::test]
async fn create_index() {
    let db = open_db().await;
    seed(&db, "ng_idx", "i1").await;
    assert_ok(&db, "CREATE INDEX idx_name ON ng_idx (name)").await;
}

#[tokio::test]
async fn drop_index() {
    let db = open_db().await;
    seed(&db, "ng_idx", "i1").await;
    assert_ok(&db, "CREATE INDEX idx_name ON ng_idx (name)").await;
    assert_ok(&db, "DROP INDEX idx_name").await;
}

// ── Parse-error guardrails ───────────────────────────────────────────────────
// These assert that out-of-grammar SQL is rejected at parse time, before the
// visitor is reached. They are NOT a statement about variant support.

#[tokio::test]
async fn create_array_is_accepted() {
    // `CREATE ARRAY` plans on Lite; a malformed dimension range is a parse error.
    let db = open_db().await;
    db.execute_sql(
        "CREATE ARRAY genome DIMS (pos INT64 [0..1000000]) ATTRS (allele TEXT) TILE_EXTENTS (1000)",
        &[],
    )
    .await
    .expect("CREATE ARRAY plans on Lite");
    let malformed = db
        .execute_sql(
            "CREATE ARRAY genome2 DIMS (pos INT64 [0, 1000000]) ATTRS (allele TEXT) TILE_EXTENTS (1000)",
            &[],
        )
        .await;
    assert!(
        malformed.is_err(),
        "a dimension range without `..` is a parse error"
    );
}

#[tokio::test]
async fn graph_match_rejected_at_parse() {
    // MATCH pattern syntax is not part of the SQL grammar Lite accepts.
    let db = open_db().await;
    let result = db
        .execute_sql(
            "SELECT * FROM MATCH (a)-[:KNOWS]->(b) WHERE a.id = 'u1'",
            &[],
        )
        .await;
    assert!(result.is_err(), "MATCH syntax must be rejected on Lite");
}

// ── Parametrized queries ──────────────────────────────────────────────────────

#[tokio::test]
async fn params_string_equality_where() {
    let db = open_db().await;
    // Seed the collection so the catalog knows it exists, then insert test rows.
    seed(&db, "params_coll", "_seed").await;
    db.execute_sql(
        "INSERT INTO params_coll (id, kind, name) VALUES ('p1', 'doc', 'alpha')",
        &[],
    )
    .await
    .expect("insert p1");
    db.execute_sql(
        "INSERT INTO params_coll (id, kind, name) VALUES ('p2', 'note', 'beta')",
        &[],
    )
    .await
    .expect("insert p2");

    // Query with a $1 string parameter — should return only 'p1'.
    let r = db
        .execute_sql(
            "SELECT id FROM params_coll WHERE kind = $1",
            &[nodedb_types::value::Value::String("doc".into())],
        )
        .await
        .expect("parametrized SELECT");

    let ids: Vec<String> = r
        .rows
        .iter()
        .filter_map(|row| row.first())
        .filter_map(|v| match v {
            nodedb_types::value::Value::String(s) => Some(s.clone()),
            _ => None,
        })
        .collect();

    assert!(
        ids.contains(&"p1".to_string()),
        "p1 must be in results; got {ids:?}"
    );
    assert!(
        !ids.contains(&"p2".to_string()),
        "p2 must not be in results; got {ids:?}"
    );
}

#[tokio::test]
async fn params_integer_equality_where() {
    let db = open_db().await;
    seed(&db, "int_params_coll", "_seed").await;
    db.execute_sql(
        "INSERT INTO int_params_coll (id, score) VALUES ('a', 10)",
        &[],
    )
    .await
    .expect("insert a");
    db.execute_sql(
        "INSERT INTO int_params_coll (id, score) VALUES ('b', 20)",
        &[],
    )
    .await
    .expect("insert b");

    let r = db
        .execute_sql(
            "SELECT id FROM int_params_coll WHERE score = $1",
            &[nodedb_types::value::Value::Integer(20)],
        )
        .await
        .expect("parametrized integer SELECT");

    let ids: Vec<String> = r
        .rows
        .iter()
        .filter_map(|row| row.first())
        .filter_map(|v| match v {
            nodedb_types::value::Value::String(s) => Some(s.clone()),
            _ => None,
        })
        .collect();

    assert!(
        ids.contains(&"b".to_string()),
        "b must be in results; got {ids:?}"
    );
    assert!(
        !ids.contains(&"a".to_string()),
        "a must not be in results; got {ids:?}"
    );
}

#[tokio::test]
async fn params_multiple_substitution() {
    let db = open_db().await;
    seed(&db, "multi_params_coll", "_seed").await;
    db.execute_sql(
        "INSERT INTO multi_params_coll (id, kind, score) VALUES ('x', 'foo', 5)",
        &[],
    )
    .await
    .expect("insert x");
    db.execute_sql(
        "INSERT INTO multi_params_coll (id, kind, score) VALUES ('y', 'foo', 99)",
        &[],
    )
    .await
    .expect("insert y");
    db.execute_sql(
        "INSERT INTO multi_params_coll (id, kind, score) VALUES ('z', 'bar', 5)",
        &[],
    )
    .await
    .expect("insert z");

    // Both kind='foo' AND score=5 — should return only 'x'.
    let r = db
        .execute_sql(
            "SELECT id FROM multi_params_coll WHERE kind = $1 AND score = $2",
            &[
                nodedb_types::value::Value::String("foo".into()),
                nodedb_types::value::Value::Integer(5),
            ],
        )
        .await
        .expect("multi-param SELECT");

    let ids: Vec<String> = r
        .rows
        .iter()
        .filter_map(|row| row.first())
        .filter_map(|v| match v {
            nodedb_types::value::Value::String(s) => Some(s.clone()),
            _ => None,
        })
        .collect();

    assert_eq!(
        ids,
        vec!["x".to_string()],
        "only x matches kind=foo AND score=5; got {ids:?}"
    );
}
