// SPDX-License-Identifier: Apache-2.0

//! Comparisons typed at plan time, as PostgreSQL types them.
//!
//! An untyped literal against a typed operand reads as that type, and text
//! that spells no value of the type fails the statement: `22P02`, or
//! `22007` for an instant. Two typed operands with no operator between them
//! fail as `42883`. A schemaless field carries no plan-time type, so its
//! comparison passes the planner and filters at run time. A number against
//! an instant column is epoch milliseconds.
//!
//! Run with:
//!   cargo nextest run -p nodedb-lite --test sql_compare_type_errors

use std::sync::Arc;

use nodedb_client::NodeDb;
use nodedb_lite::{NodeDbLite, PagedbStorageMem};
use nodedb_types::error::{ErrorCode, NodeDbError};
use nodedb_types::value::Value;

type Db = Arc<NodeDbLite<PagedbStorageMem>>;

const TYPED: &str = "cte_typed";
const LOOSE: &str = "cte_loose";

async fn open() -> Db {
    let storage = PagedbStorageMem::open_in_memory().await.expect("storage");
    NodeDbLite::open(storage).await.expect("open")
}

async fn exec_all(db: &Db, statements: &[String]) {
    for statement in statements {
        db.execute_sql(statement, &[])
            .await
            .unwrap_or_else(|e| panic!("{statement}: {e}"));
    }
}

/// A cell as PostgreSQL's text form. NULL reads as "". A decimal keeps its
/// scale.
fn text(cell: &Value) -> String {
    match cell {
        Value::Null => String::new(),
        Value::Bool(true) => "t".into(),
        Value::Bool(false) => "f".into(),
        Value::Integer(n) => n.to_string(),
        Value::Float(f) => f.to_string(),
        Value::Decimal(d) => d.to_string(),
        Value::String(s) | Value::Uuid(s) => s.clone(),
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

/// The error `query` fails with.
async fn failure(db: &Db, query: &str) -> NodeDbError {
    db.execute_sql(query, &[])
        .await
        .err()
        .unwrap_or_else(|| panic!("{query}: the statement must fail"))
}

/// The class and message `query` fails with.
async fn failure_class(db: &Db, query: &str) -> (ErrorCode, String) {
    let error = failure(db, query).await;
    (error.code(), error.message().to_string())
}

/// A strict collection with typed columns and a schemaless one, each with
/// two rows.
async fn seeded() -> Db {
    let db = open().await;
    exec_all(
        &db,
        &[
            format!(
                "CREATE COLLECTION {TYPED} (id TEXT PRIMARY KEY, n INT, at TIMESTAMP, flag BOOL) \
                 WITH (engine='document_strict')"
            ),
            format!(
                "INSERT INTO {TYPED} (id, n, at, flag) \
                 VALUES ('t1', 5, '2020-03-05 10:00:00', true)"
            ),
            format!(
                "INSERT INTO {TYPED} (id, n, at, flag) \
                 VALUES ('t2', 10, '2020-03-05 11:00:00', false)"
            ),
            format!("CREATE COLLECTION {LOOSE} WITH (engine='document_schemaless')"),
            format!("INSERT INTO {LOOSE} (id, tag, n) VALUES ('l1', 'abc', 5)"),
            format!("INSERT INTO {LOOSE} (id, tag, n) VALUES ('l2', 7, 'x')"),
        ],
    )
    .await;
    db
}

/// Text that spells no integer is `22P02` against an integer column and
/// against an integer literal.
#[tokio::test]
async fn text_against_an_integer_is_invalid_text_representation() {
    let db = seeded().await;
    let invalid = (
        ErrorCode::INVALID_TEXT_REPRESENTATION,
        "invalid input syntax for type integer: \"abc\"".to_string(),
    );
    assert_eq!(
        failure_class(&db, &format!("SELECT id FROM {TYPED} WHERE n > 'abc'")).await,
        invalid
    );
    assert_eq!(failure_class(&db, "SELECT 'abc' > 5").await, invalid);
    assert_eq!(
        failure_class(&db, &format!("SELECT id FROM {TYPED} WHERE n IN (5, 'x')"))
            .await
            .0,
        ErrorCode::INVALID_TEXT_REPRESENTATION
    );
    assert_eq!(
        keys(
            &db,
            &format!("SELECT id FROM {TYPED} WHERE n = '10' ORDER BY id")
        )
        .await,
        names(&["t2"])
    );
    assert_eq!(rows(&db, "SELECT '10' > 5").await, vec![names(&["t"])]);
}

/// Text that spells no instant is `22007`, the class PostgreSQL gives a
/// timestamp's input syntax error.
#[tokio::test]
async fn text_against_a_timestamp_is_invalid_datetime_format() {
    let db = seeded().await;
    let (code, message) =
        failure_class(&db, &format!("SELECT id FROM {TYPED} WHERE at > 'abc'")).await;
    assert_eq!(code, ErrorCode::INVALID_DATETIME_FORMAT, "{message}");
    assert!(message.contains("\"abc\""), "{message}");
    assert_eq!(
        keys(
            &db,
            &format!("SELECT id FROM {TYPED} WHERE at > '2020-03-05 10:30:00' ORDER BY id")
        )
        .await,
        names(&["t2"])
    );
}

/// Two typed operands with no operator between them are `42883`.
#[tokio::test]
async fn typed_operands_of_different_families_are_undefined_operators() {
    let db = seeded().await;
    for (query, message) in [
        (
            format!("SELECT id FROM {TYPED} WHERE n = true"),
            "operator does not exist: integer = boolean",
        ),
        (
            format!("SELECT id FROM {TYPED} WHERE flag > 1"),
            "operator does not exist: boolean > integer",
        ),
        (
            "SELECT true > 1".to_string(),
            "operator does not exist: boolean > integer",
        ),
        (
            "SELECT 'abc'::text > 5".to_string(),
            "operator does not exist: text > integer",
        ),
        (
            format!("SELECT id FROM {TYPED} WHERE at = flag"),
            "operator does not exist: timestamp without time zone = boolean",
        ),
    ] {
        assert_eq!(
            failure_class(&db, &query).await,
            (ErrorCode::UNDEFINED_FUNCTION, message.to_string()),
            "{query}"
        );
    }
}

/// A schemaless field carries no plan-time type: its comparison passes the
/// planner and filters at run time.
#[tokio::test]
async fn a_schemaless_field_defers_to_run_time() {
    let db = seeded().await;
    for (predicate, want) in [
        ("tag = 'abc'", &["l1"][..]),
        ("tag > 'a'", &["l1"][..]),
        ("tag = 7", &["l2"][..]),
        ("n > 'x'", &[][..]),
        ("n = 5", &["l1"][..]),
    ] {
        let query = format!("SELECT id FROM {LOOSE} WHERE {predicate} ORDER BY id");
        assert_eq!(keys(&db, &query).await, names(want), "{query}");
    }
}

/// A number against a timestamp column is epoch milliseconds.
#[tokio::test]
async fn a_number_against_a_timestamp_is_epoch_milliseconds() {
    let db = seeded().await;
    // `2020-03-05T10:30:00Z` is 1583404200000 ms after the epoch.
    for (predicate, want) in [
        ("at > 1583404200000", &["t2"][..]),
        ("at <= 1583404200000", &["t1"][..]),
        (
            "at BETWEEN 1583402400000 AND 1583406000000",
            &["t1", "t2"][..],
        ),
    ] {
        let query = format!("SELECT id FROM {TYPED} WHERE {predicate} ORDER BY id");
        assert_eq!(keys(&db, &query).await, names(want), "{query}");
    }
}

/// Two decimal cells of one value compare equal whatever scale they carry,
/// as in PostgreSQL: `1.5 = 1.50`. A schemaless body stores a decimal typed,
/// so the comparison, the join key, the GROUP BY key and DISTINCT read it as
/// the decimal. A decimal renders with its stored scale.
#[tokio::test]
async fn decimals_of_different_scales_are_one_value() {
    let db = open().await;
    exec_all(
        &db,
        &[
            "CREATE COLLECTION cte_pair (id TEXT PRIMARY KEY, x DECIMAL, y DECIMAL) \
             WITH (engine='document_schemaless')"
                .to_string(),
            "INSERT INTO cte_pair (id, x, y) VALUES ('p1', 1.5, 1.50)".to_string(),
            "INSERT INTO cte_pair (id, x, y) VALUES ('p2', 1.5, 2.00)".to_string(),
            "CREATE COLLECTION cte_tenths (id TEXT PRIMARY KEY, d DECIMAL(10,1)) \
             WITH (engine='document_schemaless')"
                .to_string(),
            "INSERT INTO cte_tenths (id, d) VALUES ('a1', 1.5)".to_string(),
            "INSERT INTO cte_tenths (id, d) VALUES ('a2', 2.5)".to_string(),
            "CREATE COLLECTION cte_hundredths (id TEXT PRIMARY KEY, d DECIMAL(10,2)) \
             WITH (engine='document_schemaless')"
                .to_string(),
            "INSERT INTO cte_hundredths (id, d) VALUES ('b1', 1.50)".to_string(),
            "INSERT INTO cte_hundredths (id, d) VALUES ('b2', 3.00)".to_string(),
        ],
    )
    .await;

    for (predicate, want) in [
        ("x = y", &["p1"][..]),
        ("x <> y", &["p2"][..]),
        ("x IS DISTINCT FROM y", &["p2"][..]),
        ("x IN (y)", &["p1"][..]),
        ("x < y", &["p2"][..]),
    ] {
        let query = format!("SELECT id FROM cte_pair WHERE {predicate} ORDER BY id");
        assert_eq!(keys(&db, &query).await, names(want), "{query}");
    }

    let query = "SELECT cte_tenths.id, cte_hundredths.id FROM cte_tenths \
                 JOIN cte_hundredths ON cte_tenths.d = cte_hundredths.d";
    assert_eq!(
        rows(&db, query).await,
        vec![names(&["a1", "b1"])],
        "{query}"
    );

    let query = "SELECT count(*) AS n FROM cte_pair GROUP BY x";
    assert_eq!(keys(&db, query).await, names(&["2"]), "{query}");
    let query = "SELECT d, count(*) AS n FROM cte_hundredths GROUP BY d ORDER BY d";
    assert_eq!(
        rows(&db, query).await,
        vec![names(&["1.50", "1"]), names(&["3.00", "1"])],
        "{query}"
    );
    let query = "SELECT id, d FROM cte_tenths WHERE d = 1.50";
    assert_eq!(
        rows(&db, query).await,
        vec![names(&["a1", "1.5"])],
        "{query}"
    );
    let query = "SELECT count(*) AS n FROM cte_pair GROUP BY y ORDER BY n";
    assert_eq!(keys(&db, query).await, names(&["1", "1"]), "{query}");

    exec_all(
        &db,
        &["INSERT INTO cte_pair (id, x, y) VALUES ('p3', 1.50, 9)".to_string()],
    )
    .await;
    let query = "SELECT count(*) AS n FROM cte_pair GROUP BY x";
    assert_eq!(keys(&db, query).await, names(&["3"]), "{query}");
    let query = "SELECT DISTINCT x FROM cte_pair";
    assert_eq!(keys(&db, query).await.len(), 1, "{query}");
}

/// A KV value field of type DECIMAL holds `1.5` and `1.50` as one value: a
/// GROUP BY makes one group of them, and a join on it pairs both rows.
#[tokio::test]
async fn kv_decimals_of_different_scales_are_one_value() {
    let db = open().await;
    exec_all(
        &db,
        &[
            "CREATE COLLECTION cte_kv_amt (k TEXT PRIMARY KEY, amt DECIMAL) WITH (engine='kv')"
                .to_string(),
            "INSERT INTO cte_kv_amt (k, amt) VALUES ('k1', 1.5)".to_string(),
            "INSERT INTO cte_kv_amt (k, amt) VALUES ('k2', 1.50)".to_string(),
            "INSERT INTO cte_kv_amt (k, amt) VALUES ('k3', 2)".to_string(),
            "CREATE COLLECTION cte_kv_rate (id TEXT PRIMARY KEY, amt DECIMAL(10,2)) \
             WITH (engine='document_schemaless')"
                .to_string(),
            "INSERT INTO cte_kv_rate (id, amt) VALUES ('r1', 1.5)".to_string(),
        ],
    )
    .await;

    let query = "SELECT count(*) AS n FROM cte_kv_amt GROUP BY amt ORDER BY n";
    assert_eq!(keys(&db, query).await, names(&["1", "2"]), "{query}");

    let query = "SELECT cte_kv_amt.k, cte_kv_rate.id FROM cte_kv_amt \
                 JOIN cte_kv_rate ON cte_kv_amt.amt = cte_kv_rate.amt ORDER BY cte_kv_amt.k";
    assert_eq!(
        rows(&db, query).await,
        vec![names(&["k1", "r1"]), names(&["k2", "r1"])],
        "{query}"
    );

    let query = "SELECT k, amt FROM cte_kv_amt WHERE amt = 1.5 ORDER BY k";
    assert_eq!(
        rows(&db, query).await,
        vec![names(&["k1", "1.5"]), names(&["k2", "1.50"])],
        "{query}"
    );
}
