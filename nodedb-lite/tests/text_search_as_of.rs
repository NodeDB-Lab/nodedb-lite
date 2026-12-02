// SPDX-License-Identifier: Apache-2.0

//! Full-text search at a past system-time cut.
//!
//! A text search, a score scan, and a hybrid search at `AS OF SYSTEM TIME`
//! read the text of the bodies visible at the cut: a
//! document indexed after the cut stays out, and a document removed or
//! rewritten after the cut matches its old text. The history survives a
//! restart and a flush. A collection that is not bitemporal keeps no
//! history, so a cut on it is refused.

use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use nodedb_client::NodeDb;
use nodedb_lite::{Encryption, LiteConfig, NodeDbLite, PagedbStorageDefault, StorageEngine};
use nodedb_types::document::Document;
use nodedb_types::error::ErrorCode;
use nodedb_types::value::Value;

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("clock after the epoch")
        .as_millis() as i64
}

/// A millisecond cut with writes before it and writes after it apart.
async fn cut_between() -> i64 {
    tokio::time::sleep(Duration::from_millis(5)).await;
    let cut = now_ms();
    tokio::time::sleep(Duration::from_millis(5)).await;
    cut
}

async fn open(path: &Path) -> Arc<NodeDbLite<PagedbStorageDefault>> {
    let config = LiteConfig {
        auto_flush_ms: 0,
        sync_enabled: false,
        ..LiteConfig::default()
    };
    NodeDbLite::open_at_path_with_config(path, Encryption::Plaintext, config)
        .await
        .expect("open")
}

async fn put<S: StorageEngine>(db: &NodeDbLite<S>, collection: &str, id: &str, body: &str) {
    let mut doc = Document::new(id);
    doc.set("body", Value::String(body.to_owned()));
    db.document_put(collection, doc)
        .await
        .expect("document_put");
}

async fn ids<S: StorageEngine>(db: &NodeDbLite<S>, sql: &str) -> Vec<String> {
    let result = db
        .execute_sql(sql, &[])
        .await
        .unwrap_or_else(|e| panic!("SQL {sql:?}: {e}"));
    let mut ids: Vec<String> = result
        .rows
        .into_iter()
        .map(|row| match &row[0] {
            Value::String(s) => s.clone(),
            other => panic!("id column holds {other:?}"),
        })
        .collect();
    ids.sort();
    ids
}

fn text_sql(collection: &str, query: &str, as_of: &str) -> String {
    format!("SELECT id FROM {collection} WHERE text_match(body, '{query}') {as_of}")
}

fn at(cut: i64) -> String {
    format!("AS OF SYSTEM TIME {cut}")
}

/// `tc` with `gone` indexed and removed, `kept` rewritten, and `late`
/// indexed, around the returned cut.
async fn history<S: StorageEngine>(db: &NodeDbLite<S>) -> i64 {
    db.execute_sql("CREATE COLLECTION tc WITH (bitemporal=true)", &[])
        .await
        .expect("create");
    put(db, "tc", "gone", "alpha").await;
    put(db, "tc", "kept", "beta").await;
    let cut = cut_between().await;
    put(db, "tc", "late", "alpha").await;
    put(db, "tc", "kept", "gamma").await;
    db.document_delete("tc", "gone").await.expect("delete");
    cut
}

#[tokio::test]
async fn a_text_search_at_a_cut_reads_the_text_visible_there() {
    let dir = tempfile::tempdir().expect("tempdir");
    let db = open(&dir.path().join("text_cut.db")).await;
    let cut = history(&db).await;

    assert_eq!(ids(&db, &text_sql("tc", "alpha", "")).await, ["late"]);
    assert_eq!(
        ids(&db, &text_sql("tc", "alpha", &at(cut))).await,
        ["gone"],
        "the cut hides the late document and finds the removed one"
    );
    assert!(ids(&db, &text_sql("tc", "beta", "")).await.is_empty());
    assert_eq!(ids(&db, &text_sql("tc", "beta", &at(cut))).await, ["kept"]);
    assert!(
        ids(&db, &text_sql("tc", "gamma", &at(cut)))
            .await
            .is_empty()
    );
}

#[tokio::test]
async fn a_score_scan_at_a_cut_lists_the_bodies_visible_there() {
    let dir = tempfile::tempdir().expect("tempdir");
    let db = open(&dir.path().join("score_cut.db")).await;
    let cut = history(&db).await;
    let scan = format!(
        "SELECT id, bm25_score(body, 'alpha') AS s FROM tc {}",
        at(cut)
    );
    assert_eq!(ids(&db, &scan).await, ["gone", "kept"]);
}

#[tokio::test]
async fn a_restart_keeps_the_text_history() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("text_restart.db");
    let cut = {
        let db = open(&path).await;
        let cut = history(&db).await;
        db.flush().await.expect("flush");
        db.shutdown().await;
        cut
    };
    let db = open(&path).await;
    assert_eq!(ids(&db, &text_sql("tc", "alpha", "")).await, ["late"]);
    assert_eq!(ids(&db, &text_sql("tc", "alpha", &at(cut))).await, ["gone"]);
    assert_eq!(ids(&db, &text_sql("tc", "beta", &at(cut))).await, ["kept"]);
}

#[tokio::test]
async fn a_flush_keeps_the_history_of_a_bitemporal_collection() {
    let dir = tempfile::tempdir().expect("tempdir");
    let db = open(&dir.path().join("text_flush.db")).await;
    let cut = history(&db).await;
    db.flush().await.expect("flush");
    assert_eq!(ids(&db, &text_sql("tc", "alpha", &at(cut))).await, ["gone"]);
}

#[tokio::test]
async fn a_hybrid_search_at_a_cut_reads_both_legs_there() {
    let dir = tempfile::tempdir().expect("tempdir");
    let db = open(&dir.path().join("hybrid_cut.db")).await;
    db.execute_sql("CREATE COLLECTION hc WITH (bitemporal=true)", &[])
        .await
        .expect("create");
    put(&db, "hc", "gone", "alpha").await;
    db.vector_insert_field("hc", "emb", "gone", &[1.0, 0.0], None)
        .await
        .expect("vector");
    let cut = cut_between().await;
    put(&db, "hc", "late", "alpha").await;
    db.vector_insert_field("hc", "emb", "late", &[1.0, 0.1], None)
        .await
        .expect("vector");
    db.vector_delete_field("hc", "emb", "gone")
        .await
        .expect("vector delete");
    db.document_delete("hc", "gone").await.expect("delete");

    let hybrid = |as_of: &str| {
        format!(
            "SELECT id, rrf_score(vector_distance(emb, ARRAY[1.0, 0.0]), \
             bm25_score(body, 'alpha')) AS s FROM hc ORDER BY s DESC LIMIT 5 {as_of}"
        )
    };
    assert_eq!(ids(&db, &hybrid("")).await, ["late"]);
    assert_eq!(ids(&db, &hybrid(&at(cut))).await, ["gone"]);
}

#[tokio::test]
async fn a_text_search_at_a_cut_on_a_plain_collection_is_unsupported() {
    let dir = tempfile::tempdir().expect("tempdir");
    let db = open(&dir.path().join("text_plain.db")).await;
    put(&db, "tp", "a", "alpha").await;
    let err = db
        .execute_sql(&text_sql("tp", "alpha", "AS OF SYSTEM TIME 1000"), &[])
        .await
        .expect_err("a plain collection keeps no history");
    assert_eq!(err.code(), ErrorCode::SQL_NOT_ENABLED, "{err}");
}

#[tokio::test]
async fn a_text_search_over_every_version_is_a_bad_request() {
    let dir = tempfile::tempdir().expect("tempdir");
    let db = open(&dir.path().join("text_all.db")).await;
    let _ = history(&db).await;
    let err = db
        .execute_sql(&text_sql("tc", "alpha", "AS OF SYSTEM TIME NULL"), &[])
        .await
        .expect_err("a search reads one state");
    assert!(err.to_string().contains("AS OF SYSTEM TIME NULL"), "{err}");
}

async fn exec<S: StorageEngine>(db: &NodeDbLite<S>, sql: &str) {
    db.execute_sql(sql, &[])
        .await
        .unwrap_or_else(|e| panic!("SQL {sql:?}: {e}"));
}

#[tokio::test]
async fn a_text_search_at_a_cut_before_a_sql_update_finds_the_old_text() {
    let dir = tempfile::tempdir().expect("tempdir");
    let db = open(&dir.path().join("sql_update_cut.db")).await;
    exec(&db, "CREATE COLLECTION su WITH (bitemporal=true)").await;
    exec(&db, "INSERT INTO su (id, body) VALUES ('d', 'alpha')").await;
    let cut = cut_between().await;
    exec(&db, "UPDATE su SET body = 'omega' WHERE id = 'd'").await;

    assert!(ids(&db, &text_sql("su", "alpha", "")).await.is_empty());
    assert_eq!(ids(&db, &text_sql("su", "omega", "")).await, ["d"]);
    assert_eq!(
        ids(&db, &text_sql("su", "alpha", &at(cut))).await,
        ["d"],
        "the cut before the update reads the old text without a reopen"
    );
    assert!(
        ids(&db, &text_sql("su", "omega", &at(cut)))
            .await
            .is_empty()
    );
}

#[tokio::test]
async fn a_sql_truncate_keeps_the_text_history_before_it() {
    let dir = tempfile::tempdir().expect("tempdir");
    let db = open(&dir.path().join("sql_truncate_cut.db")).await;
    exec(&db, "CREATE COLLECTION st WITH (bitemporal=true)").await;
    exec(
        &db,
        "INSERT INTO st (id, body) VALUES ('a', 'alpha'), ('b', 'beta')",
    )
    .await;
    let cut = cut_between().await;
    exec(&db, "TRUNCATE st").await;

    assert!(ids(&db, &text_sql("st", "alpha", "")).await.is_empty());
    assert!(ids(&db, &text_sql("st", "beta", "")).await.is_empty());
    assert_eq!(
        ids(&db, &text_sql("st", "alpha", &at(cut))).await,
        ["a"],
        "the truncate ends the text and keeps its history"
    );
    assert_eq!(ids(&db, &text_sql("st", "beta", &at(cut))).await, ["b"]);
}

async fn strict_history<S: StorageEngine>(db: &NodeDbLite<S>) -> (i64, i64) {
    use nodedb_types::columnar::{ColumnDef, ColumnType, StrictSchema};

    let schema = StrictSchema::new_bitemporal(vec![
        ColumnDef::required("id", ColumnType::String).with_primary_key(),
        ColumnDef::nullable("body", ColumnType::String),
        ColumnDef::nullable("label", ColumnType::String),
    ])
    .expect("schema");
    db.strict_engine()
        .create_collection("strict_text", schema)
        .await
        .expect("create strict collection");
    for (id, body) in [("gone", "alpha"), ("kept", "beta")] {
        db.strict_insert("strict_text", &strict_row(id, body))
            .await
            .expect("strict insert");
    }
    let inserted = cut_between().await;
    exec(
        db,
        "UPDATE strict_text SET body = 'gamma', label = 'new' WHERE id = 'kept'",
    )
    .await;
    exec(
        db,
        "INSERT INTO strict_text (id, body, label) VALUES ('late', 'alpha', 'old')",
    )
    .await;
    db.strict_delete("strict_text", &Value::String("gone".into()))
        .await
        .expect("strict delete");
    let changed = cut_between().await;
    (inserted, changed)
}

fn strict_row(id: &str, body: &str) -> Vec<Value> {
    vec![
        Value::Integer(0),
        Value::Integer(i64::MIN),
        Value::Integer(i64::MAX),
        Value::String(id.into()),
        Value::String(body.into()),
        Value::String("old".into()),
    ]
}

async fn check_strict_history<S: StorageEngine>(db: &NodeDbLite<S>, inserted: i64, changed: i64) {
    assert_eq!(
        ids(db, &text_sql("strict_text", "alpha", "")).await,
        ["late"]
    );
    assert_eq!(
        ids(db, &text_sql("strict_text", "alpha", &at(inserted))).await,
        ["gone"]
    );
    assert_eq!(
        ids(db, &text_sql("strict_text", "beta", &at(inserted))).await,
        ["kept"]
    );
    assert!(
        ids(db, &text_sql("strict_text", "gamma", &at(inserted)))
            .await
            .is_empty()
    );
    assert_eq!(
        ids(db, &text_sql("strict_text", "gamma", &at(changed))).await,
        ["kept"]
    );
    let filtered = |scope: &str, label: &str| {
        format!(
            "SELECT id FROM strict_text WHERE text_match(body, 'gamma') AND label = '{label}' {scope}"
        )
    };
    assert_eq!(ids(db, &filtered("", "new")).await, ["kept"]);
    assert!(ids(db, &filtered(&at(inserted), "new")).await.is_empty());
    let score_scan = format!(
        "SELECT id, bm25_score(body, 'alpha') AS s FROM strict_text {}",
        at(inserted)
    );
    assert_eq!(ids(db, &score_scan).await, ["gone", "kept"]);
}

#[tokio::test]
async fn strict_text_history_survives_changes_and_restart() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("strict_text_history.db");
    let cuts = {
        let db = open(&path).await;
        let (inserted, changed) = strict_history(&db).await;
        check_strict_history(&db, inserted, changed).await;
        db.flush().await.expect("flush");
        check_strict_history(&db, inserted, changed).await;
        db.shutdown().await;
        (inserted, changed)
    };
    let db = open(&path).await;
    check_strict_history(&db, cuts.0, cuts.1).await;
}

#[tokio::test]
async fn strict_truncate_preserves_prior_text() {
    let dir = tempfile::tempdir().expect("tempdir");
    let db = open(&dir.path().join("strict_truncate.db")).await;
    let (inserted, _) = strict_history(&db).await;
    exec(&db, "TRUNCATE strict_text").await;
    assert!(
        ids(&db, &text_sql("strict_text", "alpha", ""))
            .await
            .is_empty()
    );
    assert_eq!(
        ids(&db, &text_sql("strict_text", "alpha", &at(inserted))).await,
        ["gone"]
    );
}

#[tokio::test]
async fn sql_upsert_keeps_old_text_and_omitted_fields_after_reopen() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("upsert_text.db");
    let db = open(&path).await;
    db.execute_sql("CREATE COLLECTION overlays WITH (bitemporal=true)", &[])
        .await
        .expect("create");
    db.execute_sql(
        "UPSERT INTO overlays (id, body, kept) VALUES ('a', 'alpha', 7)",
        &[],
    )
    .await
    .expect("insert");
    assert_eq!(
        ids(&db, &text_sql("overlays", "alpha", "")).await,
        vec!["a"]
    );
    let cut = cut_between().await;
    db.execute_sql("UPSERT INTO overlays (id, body) VALUES ('a', 'beta')", &[])
        .await
        .expect("overlay");
    db.flush().await.expect("flush");
    drop(db);
    let db = open(&path).await;
    assert!(
        ids(&db, &text_sql("overlays", "alpha", ""))
            .await
            .is_empty()
    );
    assert_eq!(ids(&db, &text_sql("overlays", "beta", "")).await, vec!["a"]);
    assert_eq!(
        ids(&db, &text_sql("overlays", "alpha", &at(cut))).await,
        vec!["a"]
    );
    let current = db
        .execute_sql("SELECT body, kept FROM overlays WHERE id = 'a'", &[])
        .await
        .expect("current");
    assert_eq!(
        current.rows,
        vec![vec![Value::String("beta".into()), Value::Integer(7)]]
    );
    let past = db
        .execute_sql(
            &format!("SELECT body, kept FROM overlays AS OF SYSTEM TIME {cut}"),
            &[],
        )
        .await
        .expect("past");
    assert_eq!(
        past.rows,
        vec![vec![Value::String("alpha".into()), Value::Integer(7)]]
    );
}
