// SPDX-License-Identifier: Apache-2.0

//! Null-safe comparison and boolean tests, as in PostgreSQL.
//!
//! `IS [NOT] DISTINCT FROM` treats NULL as a value, so it is never NULL.
//! `IS [NOT] TRUE`, `IS [NOT] FALSE` and `IS [NOT] UNKNOWN` are never NULL
//! either. A non-boolean operand of a boolean test is SQLSTATE `42804`.
//! Each WHERE runs over a document, a strict and a columnar collection, on
//! the plain filter path and on the expression path.

use std::sync::Arc;

use nodedb_client::NodeDb;
use nodedb_lite::sequence::LiteSequenceDef;
use nodedb_lite::{NodeDbLite, PagedbStorageMem};
use nodedb_types::error::ErrorCode;
use nodedb_types::value::Value;

async fn open() -> Arc<NodeDbLite<PagedbStorageMem>> {
    let storage = PagedbStorageMem::open_in_memory().await.expect("storage");
    NodeDbLite::open(storage).await.expect("open")
}

async fn exec_all(db: &NodeDbLite<PagedbStorageMem>, statements: &[&str]) {
    for statement in statements {
        db.execute_sql(statement, &[])
            .await
            .unwrap_or_else(|e| panic!("{statement}: {e}"));
    }
}

/// A cell as PostgreSQL's text form. NULL reads as "".
fn text(cell: &Value) -> String {
    match cell {
        Value::Null => String::new(),
        Value::Bool(true) => "t".into(),
        Value::Bool(false) => "f".into(),
        Value::Integer(n) => n.to_string(),
        Value::String(s) => s.clone(),
        other => format!("{other:?}"),
    }
}

/// The rows `query` returns, each as its cell texts.
async fn rows(db: &NodeDbLite<PagedbStorageMem>, query: &str) -> Vec<Vec<String>> {
    db.execute_sql(query, &[])
        .await
        .unwrap_or_else(|e| panic!("{query}: {e}"))
        .rows
        .iter()
        .map(|row| row.iter().map(text).collect())
        .collect()
}

/// The first cell of every row `query` returns.
async fn keys(db: &NodeDbLite<PagedbStorageMem>, query: &str) -> Vec<String> {
    rows(db, query)
        .await
        .into_iter()
        .map(|row| row.into_iter().next().unwrap_or_default())
        .collect()
}

fn names(keys: &[&str]) -> Vec<String> {
    keys.iter().map(|k| k.to_string()).collect()
}

/// `cells` as one expected row.
fn row(cells: &[&str]) -> Vec<Vec<String>> {
    vec![cells.iter().map(|c| (*c).to_string()).collect()]
}

/// Every collection holds rows (key, a, b): ('k1', 1, 1), ('k2', 1, 2),
/// ('k3', NULL, 1), ('k4', NULL, NULL), and 'k5' with `a` 1 and no `b`.
/// Each WHERE clause and the keys it keeps, in key order.
const WHERE_CASES: &[(&str, &[&str])] = &[
    ("a IS DISTINCT FROM b", &["k2", "k3", "k5"]),
    ("a IS NOT DISTINCT FROM b", &["k1", "k4"]),
    ("a IS DISTINCT FROM 1", &["k3", "k4"]),
    ("a IS NOT DISTINCT FROM 1", &["k1", "k2", "k5"]),
    ("a IS NOT DISTINCT FROM NULL", &["k3", "k4"]),
    ("a IS DISTINCT FROM NULL", &["k1", "k2", "k5"]),
    ("1 IS DISTINCT FROM a", &["k3", "k4"]),
    ("NOT (a IS DISTINCT FROM b)", &["k1", "k4"]),
    ("a + 0 IS NOT DISTINCT FROM b", &["k1", "k4"]),
    ("a + 0 IS DISTINCT FROM b + 0", &["k2", "k3", "k5"]),
    ("b IS DISTINCT FROM 2 AND a IS NOT NULL", &["k1", "k5"]),
    (
        "a IS DISTINCT FROM b OR b IS NULL",
        &["k2", "k3", "k4", "k5"],
    ),
];

/// Run every [`WHERE_CASES`] clause as `SELECT {key} FROM {collection}
/// WHERE ... ORDER BY {key}`.
async fn check_where_cases(db: &NodeDbLite<PagedbStorageMem>, collection: &str, key: &str) {
    for (predicate, want) in WHERE_CASES {
        let query = format!("SELECT {key} FROM {collection} WHERE {predicate} ORDER BY {key}");
        assert_eq!(keys(db, &query).await, names(want), "{query}");
    }
}

/// Create `collection` with `create`, then insert the five seed rows keyed
/// by `key`.
async fn seed(db: &NodeDbLite<PagedbStorageMem>, create: &str, collection: &str, key: &str) {
    exec_all(db, &[create]).await;
    for statement in [
        format!("INSERT INTO {collection} ({key}, a, b) VALUES ('k1', 1, 1)"),
        format!("INSERT INTO {collection} ({key}, a, b) VALUES ('k2', 1, 2)"),
        format!("INSERT INTO {collection} ({key}, a, b) VALUES ('k3', NULL, 1)"),
        format!("INSERT INTO {collection} ({key}, a, b) VALUES ('k4', NULL, NULL)"),
        format!("INSERT INTO {collection} ({key}, a) VALUES ('k5', 1)"),
    ] {
        exec_all(db, &[statement.as_str()]).await;
    }
}

async fn seed_document(db: &NodeDbLite<PagedbStorageMem>) {
    seed(db, "CREATE COLLECTION nsc_doc", "nsc_doc", "id").await;
}

/// The full truth tables of both operators, NULL against NULL included.
#[tokio::test]
async fn from_less_truth_tables() {
    let db = open().await;

    let query = "SELECT 1 IS DISTINCT FROM 1, 1 IS DISTINCT FROM 2, \
                 1 IS DISTINCT FROM NULL, NULL IS DISTINCT FROM 1, \
                 NULL IS DISTINCT FROM NULL";
    assert_eq!(
        rows(&db, query).await,
        row(&["f", "t", "t", "t", "f"]),
        "{query}"
    );

    let query = "SELECT 1 IS NOT DISTINCT FROM 1, 1 IS NOT DISTINCT FROM 2, \
                 1 IS NOT DISTINCT FROM NULL, NULL IS NOT DISTINCT FROM 1, \
                 NULL IS NOT DISTINCT FROM NULL";
    assert_eq!(
        rows(&db, query).await,
        row(&["t", "f", "f", "f", "t"]),
        "{query}"
    );

    let query = "SELECT 'a' IS DISTINCT FROM 'a', 'a' IS DISTINCT FROM 'b', \
                 (1 = NULL) IS NOT DISTINCT FROM NULL";
    assert_eq!(rows(&db, query).await, row(&["f", "t", "t"]), "{query}");
}

/// A constant WHERE folds the operator at plan time.
#[tokio::test]
async fn from_less_where_folds_null_safely() {
    let db = open().await;
    assert_eq!(
        rows(&db, "SELECT 1 AS one WHERE NULL IS NOT DISTINCT FROM NULL").await,
        row(&["1"])
    );
    assert!(
        rows(&db, "SELECT 1 AS one WHERE NULL IS DISTINCT FROM NULL")
            .await
            .is_empty()
    );
}

#[tokio::test]
async fn document_where_compares_null_safely() {
    let db = open().await;
    seed_document(&db).await;
    check_where_cases(&db, "nsc_doc", "id").await;

    let query = "SELECT id, a IS DISTINCT FROM b AS d FROM nsc_doc ORDER BY id";
    let got: Vec<(String, String)> = rows(&db, query)
        .await
        .into_iter()
        .map(|r| (r[0].clone(), r[1].clone()))
        .collect();
    let want: Vec<(String, String)> = [
        ("k1", "f"),
        ("k2", "t"),
        ("k3", "t"),
        ("k4", "f"),
        ("k5", "t"),
    ]
    .iter()
    .map(|(k, v)| (k.to_string(), v.to_string()))
    .collect();
    assert_eq!(got, want, "{query}");
}

#[tokio::test]
async fn strict_where_compares_null_safely() {
    let db = open().await;
    seed(
        &db,
        "CREATE COLLECTION nsc_strict (k TEXT NOT NULL PRIMARY KEY, a BIGINT, b BIGINT) \
         WITH storage = 'strict'",
        "nsc_strict",
        "k",
    )
    .await;
    check_where_cases(&db, "nsc_strict", "k").await;
}

#[tokio::test]
async fn columnar_where_compares_null_safely() {
    let db = open().await;
    seed(
        &db,
        "CREATE COLLECTION nsc_col (id TEXT PRIMARY KEY, a BIGINT, b BIGINT) \
         WITH (engine='columnar')",
        "nsc_col",
        "id",
    )
    .await;
    check_where_cases(&db, "nsc_col", "id").await;
}

/// HAVING evaluates a null-safe comparison over each group, a NULL
/// aggregate included.
#[tokio::test]
async fn having_compares_null_safely() {
    let db = open().await;
    seed_document(&db).await;
    let grouped = "SELECT id, max(a) AS m FROM nsc_doc GROUP BY id";
    for (having, want) in [
        ("max(a) IS DISTINCT FROM 1", &["k3", "k4"][..]),
        ("max(a) IS NOT DISTINCT FROM 1", &["k1", "k2", "k5"][..]),
        ("max(a) IS NOT DISTINCT FROM NULL", &["k3", "k4"][..]),
        ("max(a) IS DISTINCT FROM max(b)", &["k2", "k3", "k5"][..]),
        ("NOT (max(a) IS DISTINCT FROM max(b))", &["k1", "k4"][..]),
        ("(max(a) > 0) IS NOT TRUE", &["k3", "k4"][..]),
        ("(max(b) > 1) IS FALSE", &["k1", "k3"][..]),
        ("(max(b) > 1) IS UNKNOWN", &["k4", "k5"][..]),
    ] {
        let query = format!("{grouped} HAVING {having} ORDER BY id");
        assert_eq!(keys(&db, &query).await, names(want), "{query}");
    }
    assert_eq!(
        rows(
            &db,
            "SELECT count(*) HAVING count(*) IS NOT DISTINCT FROM 1"
        )
        .await,
        row(&["1"])
    );
    assert!(
        rows(&db, "SELECT count(*) HAVING count(*) IS DISTINCT FROM 1")
            .await
            .is_empty()
    );
}

/// Boolean tests over a true, a false and a NULL row, and over constants.
#[tokio::test]
async fn boolean_tests_are_never_null() {
    let db = open().await;

    let query = "SELECT NULL IS TRUE, NULL IS NOT TRUE, NULL IS FALSE, \
                 NULL IS NOT FALSE, NULL IS UNKNOWN, NULL IS NOT UNKNOWN";
    assert_eq!(
        rows(&db, query).await,
        row(&["f", "t", "f", "t", "t", "f"]),
        "{query}"
    );

    let query = "SELECT true IS TRUE, true IS NOT TRUE, false IS FALSE, \
                 false IS NOT FALSE, (1 = NULL) IS UNKNOWN, true IS UNKNOWN, 't' IS TRUE";
    assert_eq!(
        rows(&db, query).await,
        row(&["t", "f", "t", "f", "t", "f", "t"]),
        "{query}"
    );

    exec_all(
        &db,
        &[
            "CREATE COLLECTION nsc_flags (k TEXT NOT NULL PRIMARY KEY, f BOOL) \
             WITH storage = 'strict'",
            "INSERT INTO nsc_flags (k, f) VALUES ('t1', true)",
            "INSERT INTO nsc_flags (k, f) VALUES ('t2', false)",
            "INSERT INTO nsc_flags (k, f) VALUES ('t3', NULL)",
        ],
    )
    .await;
    for (predicate, want) in [
        ("f IS TRUE", &["t1"][..]),
        ("f IS NOT TRUE", &["t2", "t3"][..]),
        ("f IS FALSE", &["t2"][..]),
        ("f IS NOT FALSE", &["t1", "t3"][..]),
        ("f IS UNKNOWN", &["t3"][..]),
        ("f IS NOT UNKNOWN", &["t1", "t2"][..]),
        ("NOT (f IS TRUE)", &["t2", "t3"][..]),
    ] {
        let query = format!("SELECT k FROM nsc_flags WHERE {predicate} ORDER BY k");
        assert_eq!(keys(&db, &query).await, names(want), "{query}");
    }
}

/// A non-boolean operand of a boolean test is `42804`, a constant or a
/// declared column.
#[tokio::test]
async fn a_non_boolean_boolean_test_is_a_datatype_mismatch() {
    let db = open().await;
    exec_all(
        &db,
        &[
            "CREATE COLLECTION nsc_typed (k TEXT NOT NULL PRIMARY KEY, n INT) \
           WITH storage = 'strict'",
        ],
    )
    .await;

    for query in [
        "SELECT 1 IS TRUE",
        "SELECT 1 IS NOT FALSE",
        "SELECT 1.5 IS UNKNOWN",
        "SELECT k FROM nsc_typed WHERE n IS TRUE",
    ] {
        let e = db
            .execute_sql(query, &[])
            .await
            .expect_err("a non-boolean boolean test fails");
        assert_eq!(e.code(), ErrorCode::DATATYPE_MISMATCH, "{query}: {e}");
    }
    let e = db
        .execute_sql("SELECT 1 IS TRUE", &[])
        .await
        .expect_err("a non-boolean IS TRUE fails");
    assert_eq!(
        e.message(),
        "argument of IS TRUE must be type boolean, not type integer"
    );
}

/// `IS NOT DISTINCT FROM` in a join ON matches NULL keys.
#[tokio::test]
async fn join_on_is_not_distinct_from_matches_null_keys() {
    let db = open().await;
    exec_all(
        &db,
        &[
            "CREATE COLLECTION nsc_l",
            "CREATE COLLECTION nsc_r",
            "INSERT INTO nsc_l (id, ln, k) VALUES ('l1', 'l1', 1)",
            "INSERT INTO nsc_l (id, ln, k) VALUES ('l2', 'l2', NULL)",
            "INSERT INTO nsc_l (id, ln, k) VALUES ('l3', 'l3', 2)",
            "INSERT INTO nsc_r (id, rn, k) VALUES ('r1', 'r1', 1)",
            "INSERT INTO nsc_r (id, rn, k) VALUES ('r2', 'r2', NULL)",
            "INSERT INTO nsc_r (id, rn, k) VALUES ('r3', 'r3', 3)",
        ],
    )
    .await;

    let query = "SELECT nsc_l.ln, nsc_r.rn FROM nsc_l \
                 JOIN nsc_r ON nsc_l.k IS NOT DISTINCT FROM nsc_r.k \
                 ORDER BY nsc_l.ln";
    assert_eq!(
        rows(&db, query).await,
        vec![names(&["l1", "r1"]), names(&["l2", "r2"])],
        "{query}"
    );

    let query = "SELECT nsc_l.ln, nsc_r.rn FROM nsc_l \
                 JOIN nsc_r ON nsc_l.k = nsc_r.k ORDER BY nsc_l.ln";
    assert_eq!(
        rows(&db, query).await,
        vec![names(&["l1", "r1"])],
        "{query}"
    );

    let query = "SELECT nsc_l.ln, nsc_r.rn FROM nsc_l \
                 JOIN nsc_r ON nsc_l.k IS DISTINCT FROM nsc_r.k \
                 WHERE nsc_r.rn = 'r2' ORDER BY nsc_l.ln";
    assert_eq!(
        rows(&db, query).await,
        vec![names(&["l1", "r2"]), names(&["l3", "r2"])],
        "{query}"
    );
}

/// A volatile operand runs once: `currval` shows one `nextval` step.
#[tokio::test]
async fn a_volatile_operand_runs_once() {
    let db = open().await;
    db.sequences().register(LiteSequenceDef {
        name: "nsc_seq".into(),
        start_value: 1,
        increment: 1,
        min_value: 1,
        max_value: i64::MAX,
        cycle: false,
    });

    assert_eq!(
        rows(&db, "SELECT nextval('nsc_seq') IS DISTINCT FROM 0").await,
        row(&["t"])
    );
    assert_eq!(rows(&db, "SELECT currval('nsc_seq')").await, row(&["1"]));

    assert_eq!(
        rows(&db, "SELECT nextval('nsc_seq') IS NOT DISTINCT FROM 2").await,
        row(&["t"])
    );
    assert_eq!(rows(&db, "SELECT currval('nsc_seq')").await, row(&["2"]));
}
