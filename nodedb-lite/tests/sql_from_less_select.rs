// SPDX-License-Identifier: Apache-2.0

//! A SELECT with no FROM clause reads one row of no column, as in
//! PostgreSQL.
//!
//! An aggregate runs over that row: `SELECT count(*)` is 1. WHERE and HAVING
//! keep or drop it, so `SELECT 1 WHERE false` has no row and
//! `SELECT count(*) WHERE false` is 0. A WHERE subquery and a SELECT-list
//! scalar subquery join the row. An aggregate in WHERE or GROUP BY is
//! SQLSTATE `42803`, which Lite reports as `BAD_REQUEST`.

use std::sync::Arc;

use nodedb_client::NodeDb;
use nodedb_lite::sequence::LiteSequenceDef;
use nodedb_lite::{NodeDbLite, PagedbStorageMem};
use nodedb_types::error::{ErrorCode, NodeDbError};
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

/// Create kv collection `fl_t` with `x` values 3 and 7.
async fn seed(db: &NodeDbLite<PagedbStorageMem>) {
    exec_all(
        db,
        &[
            "CREATE COLLECTION fl_t (id BIGINT PRIMARY KEY, x BIGINT) WITH (engine = 'kv')",
            "INSERT INTO fl_t (id, x) VALUES (1, 3)",
            "INSERT INTO fl_t (id, x) VALUES (2, 7)",
        ],
    )
    .await;
}

/// A cell as PostgreSQL's text form. NULL reads as "".
fn text(cell: &Value) -> String {
    match cell {
        Value::Null => String::new(),
        Value::Bool(true) => "t".into(),
        Value::Bool(false) => "f".into(),
        Value::Integer(n) => n.to_string(),
        Value::Float(f) => f.to_string(),
        Value::Decimal(d) => d.normalize().to_string(),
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

/// `cells` as one expected row.
fn row(cells: &[&str]) -> Vec<Vec<String>> {
    vec![cells.iter().map(|c| (*c).to_string()).collect()]
}

/// The error `query` fails with.
async fn error(db: &NodeDbLite<PagedbStorageMem>, query: &str) -> NodeDbError {
    db.execute_sql(query, &[])
        .await
        .expect_err("statement must fail")
}

fn sequence(name: &str) -> LiteSequenceDef {
    LiteSequenceDef {
        name: name.into(),
        start_value: 1,
        increment: 1,
        min_value: 1,
        max_value: i64::MAX,
        cycle: false,
    }
}

#[tokio::test]
async fn count_star_counts_the_one_row() {
    let db = open().await;
    assert_eq!(rows(&db, "SELECT count(*)").await, row(&["1"]));
    assert_eq!(rows(&db, "SELECT count(*) + 1 AS n").await, row(&["2"]));
}

/// An alias names the aggregate's column.
#[tokio::test]
async fn an_aliased_aggregate_takes_its_alias() {
    let db = open().await;
    let query = "SELECT count(*) AS n";
    let result = db.execute_sql(query, &[]).await.expect("count");
    assert_eq!(result.columns, ["n".to_string()]);
    assert_eq!(rows(&db, query).await, row(&["1"]));
}

/// `sum`, `max` and `avg` aggregate their argument over the one row.
#[tokio::test]
async fn aggregates_read_their_argument_once() {
    let db = open().await;
    let query = "SELECT sum(2) AS s, max(5) AS m, avg(4) AS a";
    let result = rows(&db, query).await;
    assert_eq!(result.len(), 1, "{query}: {result:?}");
    assert_eq!(result[0][0], "2", "{query}");
    assert_eq!(result[0][1], "5", "{query}");
    let avg: f64 = result[0][2]
        .parse()
        .unwrap_or_else(|e| panic!("{query}: avg {:?}: {e}", result[0][2]));
    assert_eq!(avg, 4.0, "{query}");
}

/// A plain SELECT list folds at plan time to its one row.
#[tokio::test]
async fn a_plain_select_list_is_one_row() {
    let db = open().await;
    assert_eq!(rows(&db, "SELECT 1").await, row(&["1"]));
}

/// WHERE keeps the one row when it is true, and drops it otherwise.
#[tokio::test]
async fn where_keeps_or_drops_the_one_row() {
    let db = open().await;
    for query in [
        "SELECT 1 WHERE false",
        "SELECT 1 WHERE NULL",
        "SELECT 1 WHERE 1 = 2",
    ] {
        assert!(rows(&db, query).await.is_empty(), "{query}");
    }
    assert_eq!(rows(&db, "SELECT 1 WHERE true").await, row(&["1"]));
    assert_eq!(rows(&db, "SELECT 1 WHERE 1 = 1").await, row(&["1"]));
}

/// An aggregate over no row still answers one row.
#[tokio::test]
async fn an_aggregate_over_a_dropped_row_is_one_row() {
    let db = open().await;
    assert_eq!(rows(&db, "SELECT count(*) WHERE false").await, row(&["0"]));
    assert_eq!(
        rows(&db, "SELECT count(*), max(5) WHERE 1 = 2").await,
        row(&["0", ""])
    );
}

/// An aggregate with no GROUP BY over an empty collection is one row.
#[tokio::test]
async fn an_aggregate_over_no_stored_row_is_one_row() {
    let db = open().await;
    seed(&db).await;
    assert_eq!(
        rows(&db, "SELECT count(*), max(x) FROM fl_t WHERE x > 100").await,
        row(&["0", ""])
    );
    assert!(
        rows(&db, "SELECT x, count(*) FROM fl_t WHERE x > 100 GROUP BY x")
            .await
            .is_empty()
    );
}

/// HAVING with no GROUP BY makes the one row one group.
#[tokio::test]
async fn having_keeps_or_drops_the_one_group() {
    let db = open().await;
    assert!(rows(&db, "SELECT 1 HAVING false").await.is_empty());
    assert_eq!(rows(&db, "SELECT 1 HAVING true").await, row(&["1"]));
    assert_eq!(
        rows(&db, "SELECT count(*) HAVING count(*) = 1").await,
        row(&["1"])
    );
    assert!(
        rows(&db, "SELECT count(*) HAVING count(*) > 1")
            .await
            .is_empty()
    );
}

/// A GROUP BY over a constant key makes the one row one group. With no row,
/// there is no group.
#[tokio::test]
async fn group_by_groups_the_one_row() {
    let db = open().await;
    assert_eq!(
        rows(&db, "SELECT 1 AS k, count(*) AS n GROUP BY 1").await,
        row(&["1", "1"])
    );
    assert_eq!(
        rows(&db, "SELECT count(*) GROUP BY 1 + 1").await,
        row(&["1"])
    );
    assert!(
        rows(&db, "SELECT count(*) WHERE false GROUP BY 1 + 1")
            .await
            .is_empty()
    );
}

/// An aggregate beside a scalar subquery reads the one row, and the scalar
/// reads its relation once.
#[tokio::test]
async fn an_aggregate_beside_a_scalar_subquery() {
    let db = open().await;
    seed(&db).await;
    assert_eq!(
        rows(&db, "SELECT count(*), (SELECT max(x) FROM fl_t)").await,
        row(&["1", "7"])
    );
    assert_eq!(
        rows(
            &db,
            "SELECT count(*) AS n, (SELECT max(x) FROM fl_t) AS m WHERE false"
        )
        .await,
        row(&["0", "7"])
    );
}

/// A WHERE subquery joins the one row: EXISTS, NOT EXISTS and a scalar
/// comparison keep or drop it.
#[tokio::test]
async fn a_where_subquery_keeps_or_drops_the_one_row() {
    let db = open().await;
    seed(&db).await;
    assert_eq!(
        rows(&db, "SELECT 1 WHERE EXISTS (SELECT 1 FROM fl_t)").await,
        row(&["1"])
    );
    for query in [
        "SELECT 1 WHERE NOT EXISTS (SELECT 1 FROM fl_t)",
        "SELECT 1 WHERE EXISTS (SELECT 1 FROM fl_t WHERE x > 100)",
        "SELECT 1 WHERE 10 < (SELECT max(x) FROM fl_t)",
    ] {
        assert!(rows(&db, query).await.is_empty(), "{query}");
    }
    assert_eq!(
        rows(&db, "SELECT 1 WHERE 5 < (SELECT max(x) FROM fl_t)").await,
        row(&["1"])
    );
    assert_eq!(
        rows(
            &db,
            "SELECT count(*) WHERE EXISTS (SELECT 1 FROM fl_t WHERE x > 100)"
        )
        .await,
        row(&["0"])
    );
}

/// A comparison over constants is a boolean in three-valued logic. NULL
/// compared to anything is NULL.
#[tokio::test]
async fn constant_comparisons_are_booleans() {
    let db = open().await;
    let query = "SELECT 1 = 1, 2 > 1, 'a' = 'a', 1 = 2, 'b' < 'a', 1 = NULL";
    assert_eq!(rows(&db, query).await, row(&["t", "t", "t", "f", "f", ""]));
}

/// IS NULL, IS NOT NULL, NOT, AND and OR over constants follow
/// three-valued logic.
#[tokio::test]
async fn constant_logic_follows_three_valued_logic() {
    let db = open().await;
    let query = "SELECT NULL IS NULL, 1 IS NULL, 1 IS NOT NULL, NOT (1 = 2), NOT (1 = NULL)";
    assert_eq!(rows(&db, query).await, row(&["t", "f", "t", "t", ""]));
    let query = "SELECT true AND NULL, false AND NULL, true OR NULL, false OR NULL";
    assert_eq!(rows(&db, query).await, row(&["", "f", "t", ""]));
}

/// A constant WHERE that is no boolean is `42804`, with a FROM clause or
/// without one. An untyped string reads as the boolean it spells.
#[tokio::test]
async fn a_non_boolean_where_is_a_datatype_mismatch() {
    let db = open().await;
    seed(&db).await;
    for query in [
        "SELECT 1 WHERE 2",
        "SELECT * FROM fl_t WHERE 2",
        "SELECT 1 WHERE 'a' || 'b'",
        "SELECT x FROM fl_t WHERE 1 + 1",
    ] {
        let e = error(&db, query).await;
        assert_eq!(e.code(), ErrorCode::DATATYPE_MISMATCH, "{query}: {e}");
    }
    assert_eq!(
        error(&db, "SELECT 1 WHERE 2").await.message(),
        "argument of WHERE must be type boolean, not type integer"
    );

    assert_eq!(rows(&db, "SELECT 1 WHERE 't'").await, row(&["1"]));
    assert!(rows(&db, "SELECT x FROM fl_t WHERE 'f'").await.is_empty());
    let maybe = error(&db, "SELECT 1 WHERE 'maybe'").await;
    assert_eq!(
        maybe.code(),
        ErrorCode::INVALID_TEXT_REPRESENTATION,
        "{maybe}"
    );
}

/// An aggregate in WHERE or GROUP BY is `42803`, with a FROM clause or
/// without one. `GROUP BY 1` over `count(*)` names that aggregate.
#[tokio::test]
async fn an_aggregate_in_where_or_group_by_is_a_grouping_error() {
    let db = open().await;
    seed(&db).await;
    for query in [
        "SELECT 1 WHERE count(*) > 0",
        "SELECT id FROM fl_t WHERE count(*) > 0",
        "SELECT count(*) GROUP BY 1",
        "SELECT count(*) FROM fl_t GROUP BY 1",
    ] {
        let e = error(&db, query).await;
        assert_eq!(e.code(), ErrorCode::BAD_REQUEST, "{query}: {e}");
        assert!(
            e.message()
                .starts_with("aggregate functions are not allowed in"),
            "{query}: {e}"
        );
    }
}

/// Sequence accessors nested in a FROM-less SELECT item run once each, in
/// left-to-right order.
#[tokio::test]
async fn nested_sequence_accessors_run_once_each() {
    let db = open().await;
    db.sequences().register(sequence("fl_seq"));
    assert_eq!(
        rows(&db, "SELECT nextval('fl_seq') + nextval('fl_seq') * 10").await,
        row(&["21"])
    );
    assert_eq!(rows(&db, "SELECT currval('fl_seq')").await, row(&["2"]));
    assert_eq!(
        rows(&db, "SELECT setval('fl_seq', 5) + 1").await,
        row(&["6"])
    );
    assert_eq!(rows(&db, "SELECT nextval('fl_seq')").await, row(&["6"]));
}

/// A sequence accessor on an unknown sequence is an undefined object.
#[tokio::test]
async fn an_unknown_sequence_is_an_undefined_object() {
    let db = open().await;
    let e = error(&db, "SELECT nextval('fl_absent') + 1").await;
    assert_eq!(e.code(), ErrorCode::UNDEFINED_OBJECT, "{e}");
}
