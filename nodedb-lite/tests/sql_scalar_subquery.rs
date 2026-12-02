// SPDX-License-Identifier: Apache-2.0

//! WHERE scalar subqueries.
//!
//! The star lists the outer rows' columns only. An aggregate counts the rows
//! the comparison keeps. An empty scalar is NULL. A scalar of more than one
//! row is SQLSTATE `21000`.

use std::sync::Arc;

use nodedb_client::NodeDb;
use nodedb_lite::{NodeDbLite, PagedbStorageMem};
use nodedb_types::error::ErrorCode;
use nodedb_types::result::QueryResult;
use nodedb_types::value::Value;

const ORDERS: [&str; 5] = [
    "('o1', 'u1', 10)",
    "('o2', 'u1', 30)",
    "('o3', 'u2', 20)",
    "('o4', 'u2', 5)",
    "('o5', 'u3', 7)",
];

/// `users (id, name)`, `orders (k, cust_id, amount)` and
/// `tags (t, user_id, tag)` as strict collections, plus `orders_free`
/// holding the same orders schemalessly.
async fn open() -> Arc<NodeDbLite<PagedbStorageMem>> {
    let storage = PagedbStorageMem::open_in_memory().await.expect("storage");
    let db = NodeDbLite::open(storage).await.expect("open");
    for statement in [
        "CREATE COLLECTION users (id TEXT NOT NULL PRIMARY KEY, name TEXT) \
         WITH storage = 'strict'",
        "CREATE COLLECTION orders (k TEXT NOT NULL PRIMARY KEY, cust_id TEXT, amount BIGINT) \
         WITH storage = 'strict'",
        "CREATE COLLECTION tags (t TEXT NOT NULL PRIMARY KEY, user_id TEXT, tag TEXT) \
         WITH storage = 'strict'",
        "CREATE COLLECTION orders_free",
        "INSERT INTO users (id, name) VALUES ('u1', 'ann'), ('u2', 'bob'), ('u3', 'cy')",
        "INSERT INTO tags (t, user_id, tag) VALUES ('t1', 'u1', 'gold'), ('t2', 'u2', 'silver')",
    ] {
        sql(&db, statement).await;
    }
    for values in ORDERS {
        sql(
            &db,
            &format!("INSERT INTO orders (k, cust_id, amount) VALUES {values}"),
        )
        .await;
        sql(
            &db,
            &format!("INSERT INTO orders_free (id, cust_id, amount) VALUES {values}"),
        )
        .await;
    }
    db
}

async fn sql(db: &NodeDbLite<PagedbStorageMem>, query: &str) -> QueryResult {
    db.execute_sql(query, &[])
        .await
        .unwrap_or_else(|e| panic!("{query}: {e}"))
}

/// One cell as text. A whole float or decimal renders as an integer, so a
/// sum reads the same whatever numeric type it carries.
fn text(value: &Value) -> String {
    match value {
        Value::Null => "NULL".into(),
        Value::String(s) => s.clone(),
        Value::Integer(n) => n.to_string(),
        Value::Float(f) if f.fract() == 0.0 => format!("{f:.0}"),
        Value::Float(f) => f.to_string(),
        Value::Decimal(d) => d.normalize().to_string(),
        other => format!("{other:?}"),
    }
}

/// The rows of `query`, each cell as text, in result order.
async fn rows(db: &NodeDbLite<PagedbStorageMem>, query: &str) -> Vec<Vec<String>> {
    sql(db, query)
        .await
        .rows
        .iter()
        .map(|row| row.iter().map(text).collect())
        .collect()
}

/// The rows of `query`, each cell as text, sorted.
async fn sorted_rows(db: &NodeDbLite<PagedbStorageMem>, query: &str) -> Vec<Vec<String>> {
    let mut rows = rows(db, query).await;
    rows.sort();
    rows
}

async fn names(db: &NodeDbLite<PagedbStorageMem>, query: &str) -> Vec<String> {
    sql(db, query).await.columns
}

fn row(cells: &[&str]) -> Vec<String> {
    cells.iter().map(|cell| cell.to_string()).collect()
}

#[tokio::test]
async fn a_star_over_one_table_lists_the_columns_of_the_plain_read() {
    let db = open().await;
    for collection in ["orders", "orders_free"] {
        let query = format!(
            "SELECT * FROM {collection} WHERE amount > \
             (SELECT max(o.amount) FROM {collection} o WHERE o.cust_id = 'u2')"
        );
        // max(amount) for u2 is 20, so the plain read keeps the same row.
        let plain = format!("SELECT * FROM {collection} WHERE amount > 20");
        assert_eq!(
            names(&db, &query).await,
            names(&db, &plain).await,
            "{query}"
        );
        assert_eq!(rows(&db, &query).await, rows(&db, &plain).await, "{query}");
        assert_eq!(rows(&db, &query).await.len(), 1, "{query}");
    }
    let strict = "SELECT * FROM orders WHERE amount > \
                  (SELECT max(o.amount) FROM orders o WHERE o.cust_id = 'u2')";
    assert_eq!(names(&db, strict).await, ["k", "cust_id", "amount"]);
    assert_eq!(rows(&db, strict).await, [row(&["o2", "u1", "30"])]);
}

#[tokio::test]
async fn a_sorted_and_cut_star_over_a_schemaless_table_keeps_the_plain_read() {
    let db = open().await;
    // min(amount) for u2 is 5, so o1, o2, o3 and o5 pass.
    let scalar = "SELECT * FROM orders_free WHERE amount > \
                  (SELECT min(o.amount) FROM orders_free o WHERE o.cust_id = 'u2')";
    let plain = "SELECT * FROM orders_free WHERE amount > 5";
    for (tail, kept) in [
        ("ORDER BY amount", 4),
        ("ORDER BY amount LIMIT 2", 2),
        ("ORDER BY amount DESC LIMIT 2 OFFSET 1", 2),
    ] {
        let query = format!("{scalar} {tail}");
        let read = format!("{plain} {tail}");
        assert_eq!(names(&db, &query).await, names(&db, &read).await, "{query}");
        assert_eq!(names(&db, &query).await, ["id", "document"], "{query}");
        assert_eq!(rows(&db, &query).await, rows(&db, &read).await, "{query}");
        assert_eq!(rows(&db, &query).await.len(), kept, "{query}");
    }
}

#[tokio::test]
async fn a_star_over_a_join_lists_both_tables_only() {
    let db = open().await;
    let query = "SELECT * FROM users u JOIN tags g ON g.user_id = u.id \
                 WHERE u.id > (SELECT min(t.user_id) FROM tags t)";
    // min(user_id) is u1.
    let plain = "SELECT * FROM users u JOIN tags g ON g.user_id = u.id WHERE u.id > 'u1'";
    assert_eq!(names(&db, query).await, names(&db, plain).await);
    assert_eq!(names(&db, query).await.len(), 5);
    assert_eq!(
        rows(&db, query).await,
        [row(&["u2", "bob", "t2", "u2", "silver"])]
    );
}

#[tokio::test]
async fn a_star_over_a_lateral_join_lists_both_sides_only() {
    let db = open().await;
    let lateral = "SELECT * FROM users u, LATERAL (SELECT o.amount FROM orders o \
                   WHERE o.cust_id = u.id ORDER BY o.amount DESC LIMIT 1) x";
    // min(amount) is 5.
    let query =
        format!("{lateral} WHERE x.amount > (SELECT min(amount) FROM orders) ORDER BY u.id");
    let plain = format!("{lateral} WHERE x.amount > 5 ORDER BY u.id");
    assert_eq!(names(&db, &query).await, names(&db, &plain).await);
    assert_eq!(names(&db, &query).await.len(), 3);
    assert_eq!(
        rows(&db, &query).await,
        [
            row(&["u1", "ann", "30"]),
            row(&["u2", "bob", "20"]),
            row(&["u3", "cy", "7"]),
        ]
    );
}

#[tokio::test]
async fn an_aggregate_counts_the_rows_the_comparison_keeps() {
    let db = open().await;
    // avg(amount) is 14.4, so o2 and o3 pass.
    assert_eq!(
        rows(
            &db,
            "SELECT count(*) AS n FROM orders WHERE amount > (SELECT avg(amount) FROM orders)"
        )
        .await,
        [row(&["2"])]
    );
    // min(amount) is 5, so every order but o4 passes.
    assert_eq!(
        sorted_rows(
            &db,
            "SELECT cust_id, count(*) AS n FROM orders \
             WHERE amount > (SELECT min(amount) FROM orders) GROUP BY cust_id"
        )
        .await,
        [row(&["u1", "2"]), row(&["u2", "1"]), row(&["u3", "1"])]
    );
}

#[tokio::test]
async fn a_computed_group_key_and_argument_read_the_outer_rows() {
    let db = open().await;
    // min(amount) is 5, so o4 drops.
    assert_eq!(
        sorted_rows(
            &db,
            "SELECT lower(o.cust_id) AS c, sum(o.amount * 2) AS s FROM orders o \
             WHERE o.amount > (SELECT min(amount) FROM orders) GROUP BY lower(o.cust_id)"
        )
        .await,
        [row(&["u1", "80"]), row(&["u2", "40"]), row(&["u3", "14"])]
    );
}

#[tokio::test]
async fn an_empty_scalar_keeps_no_row() {
    let db = open().await;
    for body in [
        "SELECT max(amount) FROM orders WHERE cust_id = 'zz'",
        "SELECT amount FROM orders WHERE cust_id = 'zz'",
    ] {
        let query = format!("SELECT k FROM orders WHERE amount > ({body})");
        assert!(rows(&db, &query).await.is_empty(), "{query}");
    }
}

#[tokio::test]
async fn a_scalar_named_like_an_outer_column_reads_its_own_value() {
    let db = open().await;
    // o4's amount is 5.
    assert_eq!(
        sorted_rows(
            &db,
            "SELECT k FROM orders WHERE amount > (SELECT amount FROM orders WHERE k = 'o4')"
        )
        .await,
        [row(&["o1"]), row(&["o2"]), row(&["o3"]), row(&["o5"])]
    );
}

#[tokio::test]
async fn two_scalars_in_one_where_read_their_own_values() {
    let db = open().await;
    // min is 5 and max is 30.
    assert_eq!(
        sorted_rows(
            &db,
            "SELECT k FROM orders WHERE amount > (SELECT min(amount) FROM orders) \
             AND amount < (SELECT max(amount) FROM orders)"
        )
        .await,
        [row(&["o1"]), row(&["o3"]), row(&["o5"])]
    );
}

#[tokio::test]
async fn every_scalar_shape_yields_its_value() {
    let db = open().await;
    // avg is 14.4, which rounds to 14.
    assert_eq!(
        sorted_rows(
            &db,
            "SELECT k FROM orders WHERE amount > (SELECT ROUND(avg(o.amount)) FROM orders o)"
        )
        .await,
        [row(&["o2"]), row(&["o3"])]
    );
    // The largest amount is 30.
    assert_eq!(
        sorted_rows(
            &db,
            "SELECT k FROM orders WHERE amount < \
             (SELECT o.amount FROM orders o ORDER BY o.amount DESC LIMIT 1)"
        )
        .await,
        [row(&["o1"]), row(&["o3"]), row(&["o4"]), row(&["o5"])]
    );
    // Twice o4's amount is 10.
    assert_eq!(
        rows(
            &db,
            "SELECT k FROM orders WHERE amount = \
             (SELECT o.amount * 2 FROM orders o WHERE o.k = 'o4')"
        )
        .await,
        [row(&["o1"])]
    );
}

#[tokio::test]
async fn having_filters_groups_over_a_scalar_comparison() {
    let db = open().await;
    // min is 5, so o4 drops: u1 sums 40, u2 sums 20, u3 sums 7.
    assert_eq!(
        sorted_rows(
            &db,
            "SELECT cust_id, sum(amount) AS s FROM orders \
             WHERE amount > (SELECT min(amount) FROM orders) \
             GROUP BY cust_id HAVING sum(amount) > 15"
        )
        .await,
        [row(&["u1", "40"]), row(&["u2", "20"])]
    );
}

#[tokio::test]
async fn a_scalar_of_many_rows_is_a_cardinality_violation() {
    let db = open().await;
    for query in [
        "SELECT k FROM orders WHERE amount > (SELECT amount FROM orders)",
        "SELECT count(*) FROM orders WHERE amount > (SELECT amount FROM orders)",
    ] {
        let error = db
            .execute_sql(query, &[])
            .await
            .expect_err("a scalar subquery of five rows");
        assert_eq!(
            error.code(),
            ErrorCode::CARDINALITY_VIOLATION,
            "{query}: {error}"
        );
        assert_eq!(
            error.message(),
            "more than one row returned by a subquery used as an expression"
        );
    }
}
