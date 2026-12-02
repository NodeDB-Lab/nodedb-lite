// SPDX-License-Identifier: Apache-2.0

//! Comparisons between values of different kinds.
//!
//! `Value::sql_order` is the one comparison rule:
//!
//! - A NULL operand makes the comparison NULL.
//! - Two values of one kind compare natively. Two strings compare as bytes.
//! - A string against a number, an instant or a UUID reads as that kind.
//! - Two arrays compare element by element.
//! - Any other pair is incomparable. The comparison is NULL, and
//!   `IS DISTINCT FROM` is true. A bool is not a number.
//!
//! A NULL predicate keeps no row, under the predicate and under its NOT
//! form. Each engine runs a plain filter shape and a NOT shape.
//!
//! A declared column types its comparisons at plan time, as PostgreSQL
//! does. An untyped literal reads as the column's type, and text the type
//! cannot read is `22P02`. A typed operand of another family is `42883`.
//! A schemaless field carries no plan-time type, so the rules above decide
//! it at run time.

use std::sync::Arc;

use nodedb_client::NodeDb;
use nodedb_lite::{NodeDbLite, PagedbStorageMem};
use nodedb_types::value::Value;

type Db = Arc<NodeDbLite<PagedbStorageMem>>;

async fn open() -> Db {
    let storage = PagedbStorageMem::open_in_memory().await.expect("storage");
    NodeDbLite::open(storage).await.expect("open")
}

async fn exec_all(db: &Db, statements: &[&str]) {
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
async fn rows(db: &Db, query: &str) -> Vec<Vec<String>> {
    db.execute_sql(query, &[])
        .await
        .unwrap_or_else(|e| panic!("{query}: {e}"))
        .rows
        .iter()
        .map(|row| row.iter().map(text).collect())
        .collect()
}

/// The first cell of every row `query` returns.
async fn keys(db: &Db, query: &str) -> Vec<String> {
    rows(db, query)
        .await
        .into_iter()
        .map(|row| row.into_iter().next().unwrap_or_default())
        .collect()
}

fn names(keys: &[&str]) -> Vec<String> {
    keys.iter().map(|k| k.to_string()).collect()
}

/// Every WHERE in `cases` keeps exactly the listed keys of `collection`.
async fn check(db: &Db, collection: &str, key: &str, cases: &[(&str, &[&str])]) {
    for (predicate, want) in cases {
        let query = format!("SELECT {key} FROM {collection} WHERE {predicate} ORDER BY {key}");
        assert_eq!(keys(db, &query).await, names(want), "{query}");
    }
}

/// A schemaless collection of three rows:
///
/// - `r1`: `age` is the text `'abc'`, `flag` the bool `true`, `n` the text
///   `'10'`.
/// - `r2`: `age` is `7`, `flag` the bool `false`, `n` the number `3`.
/// - `r3`: `age` is `3`, `flag` the number `1`, `n` the text `'2'`.
async fn seeded() -> Db {
    let db = open().await;
    exec_all(
        &db,
        &[
            "CREATE COLLECTION mkc_docs",
            "INSERT INTO mkc_docs (id, k, age, flag, n) VALUES ('r1', 'r1', 'abc', true, '10')",
            "INSERT INTO mkc_docs (id, k, age, flag, n) VALUES ('r2', 'r2', 7, false, 3)",
            "INSERT INTO mkc_docs (id, k, age, flag, n) VALUES ('r3', 'r3', 3, 1, '2')",
        ],
    )
    .await;
    db
}

/// Text that reads as no number has no order against a number, under the
/// predicate and under its NOT form.
#[tokio::test]
async fn document_text_against_a_number_is_null_both_ways() {
    let db = seeded().await;
    check(
        &db,
        "mkc_docs",
        "k",
        &[
            ("age > 5", &["r2"][..]),
            ("NOT (age <= 5)", &["r2"][..]),
            ("age <= 5", &["r3"][..]),
            ("NOT (age > 5)", &["r3"][..]),
            ("age <> 5", &["r2", "r3"][..]),
            ("NOT (age = 5)", &["r2", "r3"][..]),
        ],
    )
    .await;
}

/// A bool compares only with a bool, never with the number 1.
#[tokio::test]
async fn document_bool_is_not_a_number() {
    let db = seeded().await;
    check(
        &db,
        "mkc_docs",
        "k",
        &[
            ("flag = 1", &["r3"][..]),
            ("NOT (flag <> 1)", &["r3"][..]),
            ("flag <> 1", &[][..]),
            ("NOT (flag = 1)", &[][..]),
            ("flag = true", &["r1"][..]),
            ("NOT (flag <> true)", &["r1"][..]),
        ],
    )
    .await;
}

/// Two strings compare as text, so `'10' < '9'`. A string against a number
/// reads as the number.
#[tokio::test]
async fn document_strings_compare_as_text() {
    let db = seeded().await;
    assert_eq!(
        rows(&db, "SELECT '10' > '9', '10' < '9'").await,
        vec![names(&["f", "t"])]
    );
    check(
        &db,
        "mkc_docs",
        "k",
        &[
            ("n < '9'", &["r1", "r2", "r3"][..]),
            ("NOT (n >= '9')", &["r1", "r2", "r3"][..]),
            ("n > 9", &["r1"][..]),
            ("NOT (n <= 9)", &["r1"][..]),
        ],
    )
    .await;
}

/// `IN`, `NOT IN` and `NOT (IN)` treat an incomparable element as NULL.
#[tokio::test]
async fn document_in_lists_treat_an_incomparable_element_as_null() {
    let db = seeded().await;
    check(
        &db,
        "mkc_docs",
        "k",
        &[
            ("age IN (7, 'abc')", &["r1", "r2"][..]),
            ("age NOT IN (7)", &["r3"][..]),
            ("NOT (age IN (7))", &["r3"][..]),
            ("flag IN (1, 2)", &["r3"][..]),
            ("flag NOT IN (2)", &["r3"][..]),
        ],
    )
    .await;
}

/// `BETWEEN` and `NOT BETWEEN` both drop a row whose value cannot compare.
#[tokio::test]
async fn document_between_drops_an_incomparable_row_both_ways() {
    let db = seeded().await;
    check(
        &db,
        "mkc_docs",
        "k",
        &[
            ("age BETWEEN 1 AND 10", &["r2", "r3"][..]),
            ("age NOT BETWEEN 4 AND 10", &["r3"][..]),
            ("NOT (age BETWEEN 4 AND 10)", &["r3"][..]),
        ],
    )
    .await;
}

/// `IS DISTINCT FROM` is true for a pair that cannot compare, and never
/// NULL.
#[tokio::test]
async fn document_incomparable_pair_is_distinct() {
    let db = seeded().await;
    let query = "SELECT k, flag IS DISTINCT FROM 1, age IS NOT DISTINCT FROM 'abc' \
                 FROM mkc_docs ORDER BY k";
    assert_eq!(
        rows(&db, query).await,
        vec![
            names(&["r1", "t", "t"]),
            names(&["r2", "t", "f"]),
            names(&["r3", "f", "f"]),
        ],
        "{query}"
    );
    check(
        &db,
        "mkc_docs",
        "k",
        &[
            ("age IS DISTINCT FROM 'abc'", &["r2", "r3"][..]),
            ("flag IS NOT DISTINCT FROM 1", &["r3"][..]),
        ],
    )
    .await;
}

/// Two arrays compare element by element. An array does not compare with a
/// scalar.
#[tokio::test]
async fn document_arrays_compare_element_by_element() {
    let db = open().await;
    exec_all(
        &db,
        &[
            "CREATE COLLECTION mkc_arrays",
            "INSERT INTO mkc_arrays (id, k, tags) VALUES ('a1', 'a1', ARRAY[1, 2])",
            "INSERT INTO mkc_arrays (id, k, tags) VALUES ('a2', 'a2', ARRAY[1, 3])",
            "INSERT INTO mkc_arrays (id, k, tags) VALUES ('a3', 'a3', 1)",
        ],
    )
    .await;
    check(
        &db,
        "mkc_arrays",
        "k",
        &[
            ("tags = ARRAY[1, 2]", &["a1"][..]),
            ("NOT (tags <> ARRAY[1, 2])", &["a1"][..]),
            ("tags <> ARRAY[1, 2]", &["a2"][..]),
            ("tags < ARRAY[1, 3]", &["a1"][..]),
            ("tags > ARRAY[1, 2, 0]", &["a2"][..]),
        ],
    )
    .await;
}

/// The clauses every typed engine runs over a text column `t` holding
/// `'abc'`, `'10'` and `'9'` for `r1`, `r2` and `r3`, and a bool column `f`
/// holding `true`, `false` and NULL.
const TYPED_TEXT_AND_BOOL_CASES: &[(&str, &[&str])] = &[
    // Two strings compare as bytes.
    ("t > '9'", &["r1"]),
    ("NOT (t <= '9')", &["r1"]),
    ("t = '10'", &["r2"]),
    ("t IN ('9', 'abc')", &["r1", "r3"]),
    // An untyped literal reads as the column's type.
    ("f = 'true'", &["r1"]),
    ("f = true", &["r1"]),
    ("NOT (f = true)", &["r2"]),
];

/// The clauses every typed engine refuses at plan time over the same
/// columns, as PostgreSQL does: a declared text or bool column has no
/// operator against a number. SQLSTATE `42883`.
const TYPED_TEXT_AND_BOOL_ERRORS: &[(&str, &str)] = &[
    ("t > 9", "operator does not exist: text > integer"),
    ("NOT (t > 9)", "operator does not exist: text > integer"),
    ("t = 10", "operator does not exist: text = integer"),
    ("t <> 10", "operator does not exist: text <> integer"),
    (
        "t BETWEEN 5 AND 20",
        "operator does not exist: text >= integer",
    ),
    ("t IN (9, 'abc')", "operator does not exist: text = integer"),
    ("f = 1", "operator does not exist: boolean = integer"),
    (
        "NOT (f <> 1)",
        "operator does not exist: boolean <> integer",
    ),
];

/// The error `query` fails with.
async fn failure(db: &Db, query: &str) -> nodedb_types::error::NodeDbError {
    db.execute_sql(query, &[])
        .await
        .expect_err("the statement fails")
}

/// Every WHERE in `cases` fails on `collection` as an undefined operator
/// with its message.
async fn check_errors(db: &Db, collection: &str, key: &str, cases: &[(&str, &str)]) {
    for (predicate, message) in cases {
        let query = format!("SELECT {key} FROM {collection} WHERE {predicate}");
        let error = failure(db, &query).await;
        assert_eq!(
            error.code(),
            nodedb_types::error::ErrorCode::UNDEFINED_FUNCTION,
            "{query}: {error}"
        );
        assert_eq!(error.message(), *message, "{query}");
    }
}

#[tokio::test]
async fn strict_columns_follow_the_sql_order() {
    let db = open().await;
    exec_all(
        &db,
        &[
            "CREATE COLLECTION mkc_strict (k TEXT NOT NULL PRIMARY KEY, t TEXT, f BOOL, \
             n BIGINT) WITH storage = 'strict'",
            "INSERT INTO mkc_strict (k, t, f, n) VALUES ('r1', 'abc', true, 10)",
            "INSERT INTO mkc_strict (k, t, f, n) VALUES ('r2', '10', false, 3)",
            "INSERT INTO mkc_strict (k, t, f, n) VALUES ('r3', '9', NULL, 2)",
        ],
    )
    .await;
    check(&db, "mkc_strict", "k", TYPED_TEXT_AND_BOOL_CASES).await;
    check_errors(&db, "mkc_strict", "k", TYPED_TEXT_AND_BOOL_ERRORS).await;
    check(
        &db,
        "mkc_strict",
        "k",
        &[("n = '10'", &["r1"][..]), ("n > '2'", &["r1", "r2"][..])],
    )
    .await;
    // Text that spells no integer is `22P02`, under NOT as well.
    for query in [
        "SELECT k FROM mkc_strict WHERE n > 'abc'",
        "SELECT k FROM mkc_strict WHERE NOT (n > 'abc')",
    ] {
        let error = failure(&db, query).await;
        assert_eq!(
            error.code(),
            nodedb_types::error::ErrorCode::INVALID_TEXT_REPRESENTATION,
            "{query}: {error}"
        );
        assert_eq!(
            error.message(),
            "invalid input syntax for type bigint: \"abc\"",
            "{query}"
        );
    }
}

/// A columnar float compares exactly: a value within `f64::EPSILON` of a
/// literal does not equal it.
#[tokio::test]
async fn columnar_columns_follow_the_sql_order() {
    let db = open().await;
    exec_all(
        &db,
        &[
            "CREATE COLLECTION mkc_col (id TEXT PRIMARY KEY, t TEXT, f BOOL, v FLOAT64) \
             WITH (engine='columnar')",
            "INSERT INTO mkc_col (id, t, f, v) VALUES ('r1', 'abc', true, 0.0)",
            "INSERT INTO mkc_col (id, t, f, v) VALUES ('r2', '10', false, 0.00000000000000001)",
            "INSERT INTO mkc_col (id, t, f, v) VALUES ('r3', '9', NULL, 0.5)",
        ],
    )
    .await;
    check(&db, "mkc_col", "id", TYPED_TEXT_AND_BOOL_CASES).await;
    check_errors(&db, "mkc_col", "id", TYPED_TEXT_AND_BOOL_ERRORS).await;
    check(
        &db,
        "mkc_col",
        "id",
        &[
            ("v = 0", &["r1"][..]),
            ("v <> 0", &["r2", "r3"][..]),
            ("v > 0", &["r2", "r3"][..]),
            ("v = 0.5", &["r3"][..]),
            ("v = '0.5'", &["r3"][..]),
        ],
    )
    .await;
    // Text that spells no number is `22P02`, under NOT as well.
    for query in [
        "SELECT id FROM mkc_col WHERE v = 'abc'",
        "SELECT id FROM mkc_col WHERE NOT (v = 'abc')",
    ] {
        let error = failure(&db, query).await;
        assert_eq!(
            error.code(),
            nodedb_types::error::ErrorCode::INVALID_TEXT_REPRESENTATION,
            "{query}: {error}"
        );
    }
}

/// The index on `t` lists candidates for each bound. Every read rechecks
/// each candidate, so the indexed answer equals the scan's.
#[tokio::test]
async fn kv_columns_follow_the_sql_order_with_and_without_an_index() {
    let db = open().await;
    exec_all(
        &db,
        &[
            "CREATE COLLECTION mkc_kv (key TEXT PRIMARY KEY, t TEXT, f BOOL) \
             WITH (engine='kv')",
            "INSERT INTO mkc_kv (key, t, f) VALUES ('r1', 'abc', true)",
            "INSERT INTO mkc_kv (key, t, f) VALUES ('r2', '10', false)",
            "INSERT INTO mkc_kv (key, t, f) VALUES ('r3', '9', NULL)",
        ],
    )
    .await;
    check(&db, "mkc_kv", "key", TYPED_TEXT_AND_BOOL_CASES).await;
    check_errors(&db, "mkc_kv", "key", TYPED_TEXT_AND_BOOL_ERRORS).await;
    exec_all(&db, &["CREATE INDEX idx_mkc_kv_t ON mkc_kv (t)"]).await;
    check(&db, "mkc_kv", "key", TYPED_TEXT_AND_BOOL_CASES).await;
    check_errors(&db, "mkc_kv", "key", TYPED_TEXT_AND_BOOL_ERRORS).await;
}

/// A join key matches by value across integer, float and decimal kinds. A
/// bool and text that reads as no number match no number. The float
/// literals use an exponent, so each one stores as a float. The literals
/// `5.0` and `2.5` store as decimals, so the integer `5` joins the decimal
/// `5.0` and the float `2.5` joins the decimal `2.5`.
#[tokio::test]
async fn join_keys_match_by_value_and_never_across_incomparable_kinds() {
    let db = open().await;
    exec_all(
        &db,
        &[
            "CREATE COLLECTION mkj_l",
            "CREATE COLLECTION mkj_r",
            "INSERT INTO mkj_l (id, ln, x) VALUES ('l1', 'l1', 5)",
            "INSERT INTO mkj_l (id, ln, x) VALUES ('l2', 'l2', 'abc')",
            "INSERT INTO mkj_l (id, ln, x) VALUES ('l3', 'l3', true)",
            "INSERT INTO mkj_l (id, ln, x) VALUES ('l4', 'l4', 25e-1)",
            "INSERT INTO mkj_r (id, rn, y) VALUES ('r1', 'r1', 5e0)",
            "INSERT INTO mkj_r (id, rn, y) VALUES ('r2', 'r2', 25e-1)",
            "INSERT INTO mkj_r (id, rn, y) VALUES ('r3', 'r3', 1)",
            "INSERT INTO mkj_r (id, rn, y) VALUES ('r4', 'r4', 5.0)",
            "INSERT INTO mkj_r (id, rn, y) VALUES ('r5', 'r5', 2.5)",
        ],
    )
    .await;
    let query = "SELECT mkj_l.ln, mkj_r.rn FROM mkj_l \
                 JOIN mkj_r ON mkj_l.x = mkj_r.y ORDER BY mkj_l.ln, mkj_r.rn";
    assert_eq!(
        rows(&db, query).await,
        vec![
            names(&["l1", "r1"]),
            names(&["l1", "r4"]),
            names(&["l4", "r2"]),
            names(&["l4", "r5"]),
        ],
        "{query}"
    );
}

/// HAVING compares under the same rule: a group key or an aggregate that
/// cannot compare with the literal keeps no group, under NOT as well.
#[tokio::test]
async fn having_follows_the_sql_order() {
    let db = seeded().await;
    let grouped = "SELECT flag, count(*) AS c FROM mkc_docs GROUP BY flag";
    let flag_cases: [(&str, Vec<Vec<String>>); 3] = [
        ("flag = 1", vec![names(&["1", "1"])]),
        ("NOT (flag = 1)", Vec::new()),
        ("flag = true", vec![names(&["t", "1"])]),
    ];
    for (having, want) in flag_cases {
        let query = format!("{grouped} HAVING {having}");
        assert_eq!(rows(&db, &query).await, want, "{query}");
    }
    let counted = "SELECT k, count(*) AS c FROM mkc_docs GROUP BY k";
    for (having, want) in [
        ("count(*) = '1'", &["r1", "r2", "r3"][..]),
        ("count(*) > 'abc'", &[][..]),
        ("NOT (count(*) > 'abc')", &[][..]),
    ] {
        let query = format!("{counted} HAVING {having} ORDER BY k");
        assert_eq!(keys(&db, &query).await, names(want), "{query}");
    }
}
