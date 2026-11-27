// SPDX-License-Identifier: Apache-2.0

//! Correlated scalar, IN and NOT IN subqueries in WHERE.
//!
//! Each subquery reads the outer row through an equality in its WHERE
//! clause. Every expected row is the PostgreSQL result.

use std::sync::Arc;

use nodedb_client::NodeDb;
use nodedb_lite::{NodeDbLite, PagedbStorageMem};
use nodedb_types::error::ErrorCode;
use nodedb_types::result::QueryResult;
use nodedb_types::value::Value;

/// `users (id, name)`, `orders (k, cust_id, amount)` and
/// `tags (t, user_id, tag)` as strict collections.
async fn open() -> Arc<NodeDbLite<PagedbStorageMem>> {
    let storage = PagedbStorageMem::open_in_memory().await.expect("storage");
    let db = NodeDbLite::open(storage).await.expect("open");
    exec_all(
        &db,
        &[
            "CREATE COLLECTION users (id TEXT NOT NULL PRIMARY KEY, name TEXT) \
             WITH storage = 'strict'",
            "CREATE COLLECTION orders (k TEXT NOT NULL PRIMARY KEY, cust_id TEXT, amount BIGINT) \
             WITH storage = 'strict'",
            "CREATE COLLECTION tags (t TEXT NOT NULL PRIMARY KEY, user_id TEXT, tag TEXT) \
             WITH storage = 'strict'",
            "INSERT INTO users (id, name) VALUES ('u1', 'ann')",
            "INSERT INTO users (id, name) VALUES ('u2', 'bob')",
            "INSERT INTO users (id, name) VALUES ('u3', 'cy')",
            "INSERT INTO orders (k, cust_id, amount) VALUES ('o1', 'u1', 10)",
            "INSERT INTO orders (k, cust_id, amount) VALUES ('o2', 'u1', 30)",
            "INSERT INTO orders (k, cust_id, amount) VALUES ('o3', 'u2', 20)",
            "INSERT INTO orders (k, cust_id, amount) VALUES ('o4', 'u2', 5)",
            "INSERT INTO orders (k, cust_id, amount) VALUES ('o5', 'u3', 7)",
            "INSERT INTO tags (t, user_id, tag) VALUES ('t1', 'u1', 'gold')",
            "INSERT INTO tags (t, user_id, tag) VALUES ('t2', 'u2', 'silver')",
        ],
    )
    .await;
    db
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

/// The first column of every row of `query`.
async fn keys(db: &NodeDbLite<PagedbStorageMem>, query: &str) -> Vec<String> {
    rows(db, query)
        .await
        .into_iter()
        .map(|row| row.into_iter().next().unwrap_or_default())
        .collect()
}

fn list(cells: &[&str]) -> Vec<String> {
    cells.iter().map(|c| c.to_string()).collect()
}

/// The largest order per customer is o2 (u1), o3 (u2) and o5 (u3).
#[tokio::test]
async fn in_and_not_in_read_each_outer_rows_own_aggregate() {
    let db = open().await;
    let sub = "(SELECT max(o2.amount) FROM orders o2 WHERE o2.cust_id = o.cust_id)";
    let in_sql = format!("SELECT k FROM orders o WHERE o.amount IN {sub} ORDER BY k");
    assert_eq!(
        keys(&db, &in_sql).await,
        list(&["o2", "o3", "o5"]),
        "{in_sql}"
    );
    let not_in = format!("SELECT k FROM orders o WHERE o.amount NOT IN {sub} ORDER BY k");
    assert_eq!(keys(&db, &not_in).await, list(&["o1", "o4"]), "{not_in}");
}

/// u1's largest order is 30, u2's 20 and u3's 7, so only u1 passes 20.
#[tokio::test]
async fn a_correlated_scalar_compares_on_either_side() {
    let db = open().await;
    let sub = "(SELECT max(o.amount) FROM orders o WHERE o.cust_id = u.id)";
    let right = format!("SELECT u.id FROM users u WHERE 20 < {sub} ORDER BY u.id");
    assert_eq!(keys(&db, &right).await, list(&["u1"]), "{right}");
    let left = format!("SELECT u.id FROM users u WHERE {sub} > 20 ORDER BY u.id");
    assert_eq!(keys(&db, &left).await, list(&["u1"]), "{left}");

    // The average order is 14.4. An uncorrelated scalar on the left reads
    // it too.
    let uncorrelated = "SELECT k FROM orders \
                        WHERE (SELECT avg(amount) FROM orders) < amount ORDER BY k";
    assert_eq!(
        keys(&db, uncorrelated).await,
        list(&["o2", "o3"]),
        "{uncorrelated}"
    );

    // Alias hiding: `orders.cust_id` names the outer row, so each order
    // compares with its own customer's average (u1 20, u2 12.5, u3 7).
    let hidden = "SELECT k FROM orders WHERE amount < \
                  (SELECT avg(amount) FROM orders o2 WHERE o2.cust_id = orders.cust_id) \
                  ORDER BY k";
    assert_eq!(keys(&db, hidden).await, list(&["o1", "o4"]), "{hidden}");
}

/// u3 has no tag. A count over no rows is 0, never NULL.
#[tokio::test]
async fn a_count_over_no_rows_is_zero() {
    let db = open().await;
    let sub = "(SELECT count(*) FROM tags t WHERE t.user_id = u.id)";
    let eq = format!("SELECT u.id FROM users u WHERE 0 = {sub} ORDER BY u.id");
    assert_eq!(keys(&db, &eq).await, list(&["u3"]), "{eq}");
    let in_sql = format!("SELECT u.id FROM users u WHERE 0 IN {sub} ORDER BY u.id");
    assert_eq!(keys(&db, &in_sql).await, list(&["u3"]), "{in_sql}");

    // HAVING drops u3's one-order group and the empty group alike: u1 and
    // u2 have two orders each.
    let having = "SELECT u.id FROM users u WHERE 1 < \
                  (SELECT count(*) FROM orders o WHERE o.cust_id = u.id HAVING count(*) > 1) \
                  ORDER BY u.id";
    assert_eq!(keys(&db, having).await, list(&["u1", "u2"]), "{having}");
}

/// Each order compares with its own customer's computed values.
#[tokio::test]
async fn correlated_in_and_not_in_read_computed_rows() {
    let db = open().await;
    // u1 gives 25 and 45, u2 35 and 20, u3 22: only o3's 20 is among them.
    let plus_15 = "SELECT k FROM orders o WHERE o.amount IN \
                   (SELECT o2.amount + 15 AS v FROM orders o2 WHERE o2.cust_id = o.cust_id) \
                   ORDER BY k";
    assert_eq!(keys(&db, plus_15).await, list(&["o3"]), "{plus_15}");
    // u1 gives 20 and 40, u2 30 and 15, u3 17: no order's amount.
    let plus_10 = "SELECT k FROM orders o WHERE o.amount IN \
                   (SELECT o2.amount + 10 AS v FROM orders o2 WHERE o2.cust_id = o.cust_id) \
                   ORDER BY k";
    assert!(keys(&db, plus_10).await.is_empty(), "{plus_10}");
    // Twice each amount is never an amount of the same customer.
    let doubled = "SELECT k FROM orders o WHERE o.amount NOT IN \
                   (SELECT o2.amount * 2 AS v FROM orders o2 WHERE o2.cust_id = o.cust_id) \
                   ORDER BY k";
    assert_eq!(
        keys(&db, doubled).await,
        list(&["o1", "o2", "o3", "o4", "o5"]),
        "{doubled}"
    );
}

/// The NULL rules of NOT IN apply within each outer row's group.
#[tokio::test]
async fn not_in_applies_null_rules_per_group() {
    let db = open().await;
    exec_all(
        &db,
        &[
            "CREATE COLLECTION ntags (t TEXT NOT NULL PRIMARY KEY, user_id TEXT, tag TEXT) \
             WITH storage = 'strict'",
            "INSERT INTO ntags (t, user_id, tag) VALUES ('t1', 'u1', 'gold')",
            "INSERT INTO ntags (t, user_id, tag) VALUES ('t2', 'u2', 'silver')",
            "INSERT INTO ntags (t, user_id, tag) VALUES ('t3', NULL, 'ann')",
            "INSERT INTO ntags (t, user_id, tag) VALUES ('t4', 'u2', NULL)",
            "CREATE COLLECTION norders (k TEXT NOT NULL PRIMARY KEY, cust_id TEXT, amount BIGINT) \
             WITH storage = 'strict'",
            "INSERT INTO norders (k, cust_id, amount) VALUES ('o1', 'u1', 10)",
            "INSERT INTO norders (k, cust_id, amount) VALUES ('o2', 'u1', 30)",
            "INSERT INTO norders (k, cust_id, amount) VALUES ('o3', 'u2', 20)",
            "INSERT INTO norders (k, cust_id, amount) VALUES ('o4', 'u2', 5)",
            "INSERT INTO norders (k, cust_id, amount) VALUES ('o5', 'u3', 7)",
            "INSERT INTO norders (k, cust_id, amount) VALUES ('o6', NULL, 99)",
        ],
    )
    .await;

    // u1's group lacks 'ann'. u2's group holds a NULL. u3 has no group,
    // and t3's NULL user belongs to none.
    let tags = "SELECT u.id FROM users u WHERE u.name NOT IN \
                (SELECT t.tag FROM ntags t WHERE t.user_id = u.id) ORDER BY u.id";
    assert_eq!(keys(&db, tags).await, list(&["u1", "u3"]), "{tags}");

    // Each order is in its own customer's group. o6's NULL customer reads
    // an empty group, so NOT IN keeps it and IN drops it.
    let sub = "(SELECT o2.amount FROM norders o2 WHERE o2.cust_id = o.cust_id)";
    let not_in = format!("SELECT k FROM norders o WHERE o.amount NOT IN {sub} ORDER BY k");
    assert_eq!(keys(&db, &not_in).await, list(&["o6"]), "{not_in}");
    let in_sql = format!("SELECT k FROM norders o WHERE o.amount IN {sub} ORDER BY k");
    assert_eq!(
        keys(&db, &in_sql).await,
        list(&["o1", "o2", "o3", "o4", "o5"]),
        "{in_sql}"
    );
}

/// A row scalar is checked per outer row: u3 has one order, u1 two.
#[tokio::test]
async fn a_row_scalar_counts_its_rows_per_outer_row() {
    let db = open().await;
    let sub = "(SELECT o.amount FROM orders o WHERE o.cust_id = u.id)";
    let one = format!("SELECT u.id FROM users u WHERE u.id = 'u3' AND 5 < {sub} ORDER BY u.id");
    assert_eq!(keys(&db, &one).await, list(&["u3"]), "{one}");
    let every = format!("SELECT u.id FROM users u WHERE 5 < {sub} ORDER BY u.id");
    let error = db
        .execute_sql(&every, &[])
        .await
        .expect_err("u1 and u2 have two orders each");
    assert_eq!(
        error.code(),
        ErrorCode::CARDINALITY_VIOLATION,
        "{every}: {error}"
    );
    assert_eq!(
        error.message(),
        "more than one row returned by a subquery used as an expression"
    );

    // The first order by amount, descending, is 30 for u1, 20 for u2 and
    // 7 for u3.
    let first = "SELECT u.id FROM users u WHERE 25 < \
                 (SELECT o.amount FROM orders o WHERE o.cust_id = u.id \
                 ORDER BY o.amount DESC LIMIT 1) ORDER BY u.id";
    assert_eq!(keys(&db, first).await, list(&["u1"]), "{first}");
}

/// The comparison drops rows before the outer GROUP BY: o1 (10 < 20) and
/// o4 (5 < 12.5) remain.
#[tokio::test]
async fn a_correlated_scalar_filters_rows_before_an_outer_group_by() {
    let db = open().await;
    let query = "SELECT o.cust_id, sum(o.amount) AS s FROM orders o WHERE o.amount < \
                 (SELECT avg(o2.amount) FROM orders o2 WHERE o2.cust_id = o.cust_id) \
                 GROUP BY o.cust_id ORDER BY o.cust_id";
    assert_eq!(
        rows(&db, query).await,
        vec![list(&["u1", "10"]), list(&["u2", "5"])],
        "{query}"
    );
}

/// A scalar subquery in the SELECT list never makes the outer query an
/// aggregate: there is one row per user, or a typed refusal.
#[tokio::test]
async fn a_select_list_scalar_keeps_every_outer_row() {
    let db = open().await;
    let query = "SELECT (SELECT count(*) FROM orders) AS n FROM users ORDER BY n";
    match db.execute_sql(query, &[]).await {
        Ok(result) => {
            let cells: Vec<String> = result.rows.iter().map(|row| text(&row[0])).collect();
            assert_eq!(cells, list(&["5", "5", "5"]), "{query}");
        }
        Err(error) => assert_eq!(
            error.code(),
            ErrorCode::SQL_NOT_ENABLED,
            "{query}: expected a typed refusal, got {error}"
        ),
    }
}

/// Two aliases of one aggregate each receive its value.
#[tokio::test]
async fn two_aliases_of_one_aggregate_each_hold_its_value() {
    let db = open().await;
    let query = "SELECT cust_id, count(*) AS a, count(*) AS b FROM orders \
                 GROUP BY cust_id ORDER BY cust_id";
    let result = sql(&db, query).await;
    assert_eq!(result.columns, ["cust_id", "a", "b"], "{query}");
    assert_eq!(
        rows(&db, query).await,
        vec![
            list(&["u1", "2", "2"]),
            list(&["u2", "2", "2"]),
            list(&["u3", "1", "1"]),
        ],
        "{query}"
    );
    let ungrouped = "SELECT count(*) AS a, count(*) AS b FROM orders";
    assert_eq!(
        rows(&db, ungrouped).await,
        vec![list(&["5", "5"])],
        "{ungrouped}"
    );
}
