// SPDX-License-Identifier: Apache-2.0

//! SQL three-valued logic for comparisons against NULL.
//!
//! A comparison with a NULL operand is unknown. A WHERE clause keeps only
//! rows whose predicate is true, so an unknown predicate drops the row.
//! `NOT` of unknown stays unknown. Each query runs on the plain filter path
//! and on the expression path, where the left side is a computed value.

use std::sync::Arc;

use nodedb_client::NodeDb;
use nodedb_lite::{NodeDbLite, PagedbStorageMem};
use nodedb_types::result::QueryResult;
use nodedb_types::value::Value;

async fn open() -> Arc<NodeDbLite<PagedbStorageMem>> {
    let storage = PagedbStorageMem::open_in_memory().await.expect("storage");
    NodeDbLite::open(storage).await.expect("open")
}

async fn exec_all(db: &NodeDbLite<PagedbStorageMem>, statements: &[&str]) {
    for statement in statements {
        sql(db, statement).await;
    }
}

async fn sql(db: &NodeDbLite<PagedbStorageMem>, query: &str) -> QueryResult {
    db.execute_sql(query, &[])
        .await
        .unwrap_or_else(|e| panic!("{query}: {e}"))
}

/// The first column of every row `query` returns, as text.
async fn keys(db: &NodeDbLite<PagedbStorageMem>, query: &str) -> Vec<String> {
    sql(db, query)
        .await
        .rows
        .iter()
        .map(|row| match row.first() {
            Some(Value::String(s)) => s.clone(),
            other => format!("{other:?}"),
        })
        .collect()
}

fn names(keys: &[&str]) -> Vec<String> {
    keys.iter().map(|k| k.to_string()).collect()
}

/// A boolean cell as `true` or `false`, and a NULL cell as `NULL`.
fn bool_cell(cell: &Value) -> &'static str {
    match cell {
        Value::Bool(true) => "true",
        Value::Bool(false) => "false",
        Value::Null => "NULL",
        other => panic!("not a boolean cell: {other:?}"),
    }
}

/// `ncs_t` rows (k, a): ('r1', 10), ('r2', NULL), ('r3', 5), and 'r4' with
/// no `a` field.
async fn seed_schemaless(db: &NodeDbLite<PagedbStorageMem>) {
    exec_all(
        db,
        &[
            "CREATE COLLECTION ncs_t",
            "INSERT INTO ncs_t (id, k, a) VALUES ('r1', 'r1', 10)",
            "INSERT INTO ncs_t (id, k, a) VALUES ('r2', 'r2', NULL)",
            "INSERT INTO ncs_t (id, k, a) VALUES ('r3', 'r3', 5)",
            "INSERT INTO ncs_t (id, k) VALUES ('r4', 'r4')",
        ],
    )
    .await;
}

/// Each WHERE clause and the keys it keeps, ordered by `k`.
const SCHEMALESS_CASES: &[(&str, &[&str])] = &[
    ("a > 6", &["r1"]),
    ("NOT (a > 6)", &["r3"]),
    ("a <> 5", &["r1"]),
    ("a + 1 > 6", &["r1"]),
    ("NOT (a + 1 > 6)", &["r3"]),
    ("a + 1 > 6 OR k = 'r2'", &["r1", "r2"]),
    ("(a + 1 > 6) IS NULL", &["r2", "r4"]),
    (
        "CASE WHEN a + 1 > 6 THEN 1 ELSE 0 END = 0",
        &["r2", "r3", "r4"],
    ),
    ("a + 0 IN (10, NULL)", &["r1"]),
    ("a + 0 NOT IN (10, NULL)", &[]),
    ("a + 0 BETWEEN 1 AND 20", &["r1", "r3"]),
    ("coalesce(a, 0) + 1 > 6", &["r1"]),
];

/// The strict-collection WHERE clauses and the keys each keeps.
const STRICT_CASES: &[(&str, &[&str])] = &[
    ("a > 6", &["r1"]),
    ("NOT (a > 6)", &["r3"]),
    ("a <> 5", &["r1"]),
    ("a + 1 > 6", &["r1"]),
    ("NOT (a + 1 > 6)", &["r3"]),
    ("a + 0 NOT IN (10, NULL)", &[]),
    ("(a + 1 > 6) IS NULL", &["r2", "r4"]),
];

#[tokio::test]
async fn where_drops_rows_whose_predicate_is_null() {
    let db = open().await;
    seed_schemaless(&db).await;
    for (predicate, want) in SCHEMALESS_CASES {
        let query = format!("SELECT k FROM ncs_t WHERE {predicate} ORDER BY k");
        assert_eq!(keys(&db, &query).await, names(want), "{query}");
    }
}

#[tokio::test]
async fn a_projected_comparison_with_null_is_null() {
    let db = open().await;
    seed_schemaless(&db).await;
    let query = "SELECT k, a + 1 > 6 AS b FROM ncs_t ORDER BY k";
    let got: Vec<(String, &str)> = sql(&db, query)
        .await
        .rows
        .iter()
        .map(|row| {
            let key = match &row[0] {
                Value::String(s) => s.clone(),
                other => format!("{other:?}"),
            };
            (key, bool_cell(&row[1]))
        })
        .collect();
    assert_eq!(
        got,
        vec![
            ("r1".to_string(), "true"),
            ("r2".to_string(), "NULL"),
            ("r3".to_string(), "false"),
            ("r4".to_string(), "NULL"),
        ],
        "{query}"
    );
}

/// ORDER BY keeps PostgreSQL's NULL placement: NULLs sort last ascending.
#[tokio::test]
async fn order_by_places_nulls_last() {
    let db = open().await;
    seed_schemaless(&db).await;
    let query = "SELECT k FROM ncs_t ORDER BY a, k";
    assert_eq!(
        keys(&db, query).await,
        names(&["r3", "r1", "r2", "r4"]),
        "{query}"
    );
}

/// A strict collection stores the missing `a` of 'r4' as NULL. Its rows
/// answer the same as the schemaless rows.
#[tokio::test]
async fn a_strict_collection_drops_null_predicates() {
    let db = open().await;
    exec_all(
        &db,
        &[
            "CREATE COLLECTION ncs_s (k TEXT NOT NULL PRIMARY KEY, a BIGINT) \
             WITH storage = 'strict'",
            "INSERT INTO ncs_s (k, a) VALUES ('r1', 10)",
            "INSERT INTO ncs_s (k, a) VALUES ('r2', NULL)",
            "INSERT INTO ncs_s (k, a) VALUES ('r3', 5)",
            "INSERT INTO ncs_s (k) VALUES ('r4')",
        ],
    )
    .await;
    for (predicate, want) in STRICT_CASES {
        let query = format!("SELECT k FROM ncs_s WHERE {predicate} ORDER BY k");
        assert_eq!(keys(&db, &query).await, names(want), "{query}");
    }
}

/// The `<>` and `NOT IN` clauses every engine case runs over a value column
/// `v` holding 10, NULL, 5 and an omitted value. Only the row holding 10
/// passes each one, except a `NOT IN` list holding NULL, which passes none.
const ENGINE_CASES: &[(&str, &[&str])] = &[
    ("v <> 5", &["r1"]),
    ("v NOT IN (5)", &["r1"]),
    ("v NOT IN (5, NULL)", &[]),
    ("v + 0 <> 5", &["r1"]),
    ("NOT (v = 5)", &["r1"]),
];

/// Run every [`ENGINE_CASES`] clause as `SELECT {key} FROM {collection}
/// WHERE ... ORDER BY {key}`.
async fn check_engine_cases(db: &NodeDbLite<PagedbStorageMem>, collection: &str, key: &str) {
    for (predicate, want) in ENGINE_CASES {
        let query = format!("SELECT {key} FROM {collection} WHERE {predicate} ORDER BY {key}");
        assert_eq!(keys(db, &query).await, names(want), "{query}");
    }
}

#[tokio::test]
async fn a_columnar_null_value_fails_ne_and_not_in() {
    let db = open().await;
    exec_all(
        &db,
        &[
            "CREATE COLLECTION ncs_col (id TEXT PRIMARY KEY, v BIGINT) WITH (engine='columnar')",
            "INSERT INTO ncs_col (id, v) VALUES ('r1', 10)",
            "INSERT INTO ncs_col (id, v) VALUES ('r2', NULL)",
            "INSERT INTO ncs_col (id, v) VALUES ('r3', 5)",
            "INSERT INTO ncs_col (id) VALUES ('r4')",
        ],
    )
    .await;
    check_engine_cases(&db, "ncs_col", "id").await;
}

/// A text column repeats its values, so it runs the same clauses over a
/// NULL text cell.
#[tokio::test]
async fn a_columnar_null_text_fails_ne_and_not_in() {
    let db = open().await;
    exec_all(
        &db,
        &[
            "CREATE COLLECTION ncs_tag (id TEXT PRIMARY KEY, t TEXT) WITH (engine='columnar')",
            "INSERT INTO ncs_tag (id, t) VALUES ('r1', 'a')",
            "INSERT INTO ncs_tag (id, t) VALUES ('r2', NULL)",
            "INSERT INTO ncs_tag (id, t) VALUES ('r3', 'x')",
            "INSERT INTO ncs_tag (id) VALUES ('r4')",
        ],
    )
    .await;
    for (predicate, want) in [
        ("t <> 'x'", &["r1"][..]),
        ("t NOT IN ('x')", &["r1"][..]),
        ("t <> 'absent'", &["r1", "r3"][..]),
        ("t NOT IN ('absent')", &["r1", "r3"][..]),
    ] {
        let query = format!("SELECT id FROM ncs_tag WHERE {predicate} ORDER BY id");
        assert_eq!(keys(&db, &query).await, names(want), "{query}");
    }
}

#[tokio::test]
async fn a_kv_null_value_fails_ne_and_not_in() {
    let db = open().await;
    exec_all(
        &db,
        &[
            "CREATE COLLECTION ncs_kv (key TEXT PRIMARY KEY, v BIGINT) WITH (engine='kv')",
            "INSERT INTO ncs_kv (key, v) VALUES ('r1', 10)",
            "INSERT INTO ncs_kv (key, v) VALUES ('r2', NULL)",
            "INSERT INTO ncs_kv (key, v) VALUES ('r3', 5)",
            "INSERT INTO ncs_kv (key) VALUES ('r4')",
        ],
    )
    .await;
    check_engine_cases(&db, "ncs_kv", "key").await;
}

/// A HAVING comparison over a NULL aggregate is unknown, so the group
/// drops, and so it does under `NOT`.
#[tokio::test]
async fn having_drops_groups_whose_predicate_is_null() {
    let db = open().await;
    seed_schemaless(&db).await;
    let grouped = "SELECT k, max(a) AS m FROM ncs_t GROUP BY k";
    for (having, want) in [
        ("max(a) > 6", &["r1"][..]),
        ("NOT (max(a) > 6)", &["r3"][..]),
        ("max(a) <> 5", &["r1"][..]),
        ("max(a) + 1 > 6", &["r1"][..]),
    ] {
        let query = format!("{grouped} HAVING {having} ORDER BY k");
        assert_eq!(keys(&db, &query).await, names(want), "{query}");
    }
}

/// A point read of a NULL key matches no row.
#[tokio::test]
async fn a_key_equal_to_null_matches_no_row() {
    let db = open().await;
    exec_all(
        &db,
        &[
            "CREATE COLLECTION ncs_p (k TEXT NOT NULL PRIMARY KEY, a BIGINT) \
             WITH storage = 'strict'",
            "INSERT INTO ncs_p (k, a) VALUES ('r1', 1)",
            "INSERT INTO ncs_p (k, a) VALUES ('r2', 2)",
        ],
    )
    .await;
    for query in [
        "SELECT k FROM ncs_p WHERE k = NULL",
        "SELECT k FROM ncs_p WHERE a = NULL",
        "SELECT k FROM ncs_p WHERE a IN (NULL)",
    ] {
        assert!(keys(&db, query).await.is_empty(), "{query}");
    }
}

/// A write whose WHERE names a NULL key changes no row.
#[tokio::test]
async fn a_write_keyed_by_null_changes_no_row() {
    let db = open().await;
    exec_all(
        &db,
        &[
            "CREATE COLLECTION ncs_w (k TEXT NOT NULL PRIMARY KEY, a BIGINT) \
             WITH storage = 'strict'",
            "INSERT INTO ncs_w (k, a) VALUES ('r1', 1)",
            "INSERT INTO ncs_w (k, a) VALUES ('r2', 2)",
            "CREATE COLLECTION ncs_wkv (key TEXT PRIMARY KEY, v BIGINT) WITH (engine='kv')",
            "INSERT INTO ncs_wkv (key, v) VALUES ('Null', 1)",
            "INSERT INTO ncs_wkv (key, v) VALUES ('r2', 2)",
            "DELETE FROM ncs_w WHERE k = NULL",
            "UPDATE ncs_w SET a = 9 WHERE k = NULL",
            "DELETE FROM ncs_wkv WHERE key = NULL",
        ],
    )
    .await;
    assert_eq!(
        keys(&db, "SELECT k FROM ncs_w WHERE a < 3 ORDER BY k").await,
        names(&["r1", "r2"])
    );
    assert_eq!(
        keys(&db, "SELECT key FROM ncs_wkv ORDER BY key").await,
        names(&["Null", "r2"])
    );
}
