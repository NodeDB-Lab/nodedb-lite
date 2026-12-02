// SPDX-License-Identifier: Apache-2.0

//! HAVING and ORDER BY over a computed GROUP BY key read the key's value per
//! group, as in PostgreSQL.
//!
//! Each form runs on a schemaless and a strict document collection: the
//! expression as written, its SELECT alias, a positional GROUP BY, a
//! qualified column, and the key nested inside a larger expression. A column
//! that is neither grouped nor inside an aggregate is the planner's
//! `UngroupedColumn` error. Lite sends it as `BAD_REQUEST` with the planner's
//! message and no SQLSTATE `42803`. A SELECT-list item matches a computed key
//! with or without the relation's qualifier. `GROUP BY ALL` groups by every
//! SELECT-list item that holds no aggregate.
//!
//! Run with:
//!   cargo nextest run -p nodedb-lite --test sql_having_group_key

use std::sync::Arc;

use nodedb_client::NodeDb;
use nodedb_lite::{NodeDbLite, PagedbStorageMem};
use nodedb_types::error::{ErrorCode, NodeDbError};
use nodedb_types::value::Value;

type Db = Arc<NodeDbLite<PagedbStorageMem>>;

/// The collections each case runs on, created by [`seed`].
const COLLECTIONS: [&str; 2] = ["hgk_docs", "hgk_strict"];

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

/// A cell as PostgreSQL's text form. NULL reads as "".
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

/// The rows `query` returns, in result order.
async fn rows(db: &Db, query: &str) -> Vec<Vec<String>> {
    db.execute_sql(query, &[])
        .await
        .unwrap_or_else(|e| panic!("{query}: {e}"))
        .rows
        .iter()
        .map(|row| row.iter().map(text).collect())
        .collect()
}

/// The rows `query` returns, sorted.
async fn sorted_rows(db: &Db, query: &str) -> Vec<Vec<String>> {
    let mut rows = rows(db, query).await;
    rows.sort();
    rows
}

/// `rows` as expected result rows.
fn expected(rows: &[&[&str]]) -> Vec<Vec<String>> {
    rows.iter()
        .map(|cells| cells.iter().map(|c| (*c).to_string()).collect())
        .collect()
}

/// The error `query` fails with.
async fn failure(db: &Db, query: &str) -> NodeDbError {
    db.execute_sql(query, &[])
        .await
        .err()
        .unwrap_or_else(|| panic!("{query}: the statement must fail"))
}

/// Create both collections with `t` values `X`, `x`, `Yy` and `abc`.
///
/// `lower(t)` groups them as `x` (2 rows), `yy` (1) and `abc` (1).
async fn seed() -> Db {
    let db = open().await;
    let mut statements = vec![
        "CREATE COLLECTION hgk_docs WITH (engine='document_schemaless')".to_string(),
        "CREATE COLLECTION hgk_strict (id TEXT PRIMARY KEY, t TEXT) \
         WITH (engine='document_strict')"
            .to_string(),
    ];
    for collection in COLLECTIONS {
        statements.push(format!(
            "INSERT INTO {collection} (id, t) VALUES \
             ('r1', 'X'), ('r2', 'x'), ('r3', 'Yy'), ('r4', 'abc')"
        ));
    }
    exec_all(&db, &statements).await;
    db
}

/// Create `hgk_sums_docs` and `hgk_sums_strict` with `(t, n, v)` rows
/// `(a, 1, 10)`, `(a, 1, 5)` and `(b, 2, 7)`.
async fn seed_sums() -> (Db, [&'static str; 2]) {
    let db = open().await;
    let collections = ["hgk_sums_docs", "hgk_sums_strict"];
    let mut statements = vec![
        "CREATE COLLECTION hgk_sums_docs WITH (engine='document_schemaless')".to_string(),
        "CREATE COLLECTION hgk_sums_strict (id TEXT PRIMARY KEY, t TEXT, n INT, v INT) \
         WITH (engine='document_strict')"
            .to_string(),
    ];
    for collection in collections {
        statements.push(format!(
            "INSERT INTO {collection} (id, t, n, v) VALUES \
             ('r1', 'a', 1, 10), ('r2', 'a', 1, 5), ('r3', 'b', 2, 7)"
        ));
    }
    exec_all(&db, &statements).await;
    (db, collections)
}

/// Every HAVING form keeps exactly the group `x`.
#[tokio::test]
async fn having_reads_a_computed_key_in_every_form() {
    let db = seed().await;

    for c in COLLECTIONS {
        for (group_by, having) in [
            ("lower(t)", "lower(t) = 'x'".to_string()),
            ("lower(t)", "l = 'x'".to_string()),
            ("1", "lower(t) = 'x'".to_string()),
            ("1", "l = 'x'".to_string()),
            ("l", "lower(t) = 'x'".to_string()),
            ("lower(t)", "LOWER(T) = 'x'".to_string()),
            ("lower(t)", format!("lower({c}.t) = 'x'")),
            ("lower(t)", "lower(t) || 'a' = 'xa'".to_string()),
        ] {
            let query = format!(
                "SELECT lower(t) AS l, count(*) FROM {c} GROUP BY {group_by} HAVING {having}"
            );
            assert_eq!(
                sorted_rows(&db, &query).await,
                expected(&[&["x", "2"]]),
                "{query}"
            );
        }
    }
}

/// A key nested inside a function keeps every group it matches.
#[tokio::test]
async fn having_reads_a_key_nested_in_a_function() {
    let db = seed().await;

    for c in COLLECTIONS {
        let query = format!(
            "SELECT lower(t) AS l, count(*) FROM {c} GROUP BY lower(t) \
             HAVING length(lower(t)) > 1"
        );
        assert_eq!(
            sorted_rows(&db, &query).await,
            expected(&[&["abc", "1"], &["yy", "1"]]),
            "{query}"
        );
    }
}

/// ORDER BY reads the key as written and nested inside a function.
#[tokio::test]
async fn order_by_reads_a_computed_key() {
    let db = seed().await;

    for c in COLLECTIONS {
        let query =
            format!("SELECT lower(t) AS l, count(*) FROM {c} GROUP BY lower(t) ORDER BY lower(t)");
        assert_eq!(
            rows(&db, &query).await,
            expected(&[&["abc", "1"], &["x", "2"], &["yy", "1"]]),
            "{query}"
        );
        let query = format!(
            "SELECT lower(t) AS l, count(*) FROM {c} GROUP BY lower(t) \
             ORDER BY length(lower({c}.t)) DESC"
        );
        assert_eq!(
            rows(&db, &query).await,
            expected(&[&["abc", "1"], &["yy", "1"], &["x", "2"]]),
            "{query}"
        );
    }
}

/// A column read outside its computed key has no value per group.
#[tokio::test]
async fn an_ungrouped_column_in_having_is_a_grouping_error() {
    let db = seed().await;

    for c in COLLECTIONS {
        let query =
            format!("SELECT lower(t) AS l, count(*) FROM {c} GROUP BY lower(t) HAVING t = 'x'");
        let error = failure(&db, &query).await;
        assert_eq!(error.code(), ErrorCode::BAD_REQUEST, "{query}: {error}");
        assert_eq!(
            error.message(),
            format!(
                "column \"{c}.t\" must appear in the GROUP BY clause or be used in an \
                 aggregate function"
            ),
            "{query}"
        );
    }
}

/// A SELECT item matches a computed key with or without the qualifier, as
/// written and nested inside a function.
#[tokio::test]
async fn a_select_item_matches_a_key_with_or_without_its_qualifier() {
    let db = seed().await;

    for c in COLLECTIONS {
        for (item, group_by, groups) in [
            ("lower(c.t)", "lower(t)", ["abc", "x", "yy"]),
            ("lower(t)", "lower(c.t)", ["abc", "x", "yy"]),
            ("upper(lower(c.t))", "lower(t)", ["ABC", "X", "YY"]),
            ("upper(lower(t))", "lower(c.t)", ["ABC", "X", "YY"]),
        ] {
            let query = format!("SELECT {item}, count(*) FROM {c} c GROUP BY {group_by}");
            assert_eq!(
                sorted_rows(&db, &query).await,
                expected(&[&[groups[0], "1"], &[groups[1], "2"], &[groups[2], "1"]]),
                "{query}"
            );
        }
    }
}

/// `GROUP BY ALL` groups by each item without an aggregate, so HAVING binds
/// to the alias of a computed key.
#[tokio::test]
async fn group_by_all_binds_having_to_a_computed_key() {
    let db = seed().await;

    for c in COLLECTIONS {
        let query = format!("SELECT lower(t) AS l, count(*) FROM {c} GROUP BY ALL HAVING l = 'x'");
        assert_eq!(
            sorted_rows(&db, &query).await,
            expected(&[&["x", "2"]]),
            "{query}"
        );
    }
}

/// `GROUP BY ALL` groups by every non-aggregate item in SELECT order.
#[tokio::test]
async fn group_by_all_groups_by_every_plain_item() {
    let (db, collections) = seed_sums().await;

    for c in collections {
        let query = format!("SELECT t, n, sum(v) FROM {c} GROUP BY ALL ORDER BY t");
        assert_eq!(
            rows(&db, &query).await,
            expected(&[&["a", "1", "15"], &["b", "2", "7"]]),
            "{query}"
        );
    }
}

/// `GROUP BY ALL` over aggregates only gives one group of every row.
#[tokio::test]
async fn group_by_all_over_aggregates_only_is_one_group() {
    let db = seed().await;

    for c in COLLECTIONS {
        let query = format!("SELECT count(*) FROM {c} GROUP BY ALL");
        assert_eq!(rows(&db, &query).await, expected(&[&["4"]]), "{query}");
    }
}
