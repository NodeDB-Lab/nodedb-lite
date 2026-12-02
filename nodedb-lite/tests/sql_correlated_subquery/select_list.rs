// SPDX-License-Identifier: Apache-2.0
//! Scalar subqueries in the SELECT list.
//!
//! Each one reads one value per output row: per outer row, per group, or
//! once for a SELECT with no FROM clause. Every expected row is the
//! PostgreSQL result.

use nodedb_types::error::ErrorCode;

use super::support::{exec_all, keys, list, open, refusal, refusal_code, rows, sql, table};

/// The message of a scalar subquery that gives one output row two or more
/// values.
const MANY_ROWS: &str = "more than one row returned by a subquery used as an expression";

/// The message every grouping error holds.
const UNGROUPED: &str = "must appear in the GROUP BY clause";

/// A scalar subquery in the SELECT list never makes the outer query an
/// aggregate: there is one row per user.
#[tokio::test]
async fn a_select_list_scalar_keeps_every_outer_row() {
    let db = open().await;
    let query = "SELECT (SELECT count(*) FROM orders) AS n FROM users ORDER BY n";
    assert_eq!(keys(&db, query).await, list(&["5", "5", "5"]), "{query}");
    let result = sql(&db, query).await;
    assert_eq!(result.columns, ["n"], "{query}");

    // Two rows for every outer row is a cardinality error.
    let many = "SELECT (SELECT amount FROM orders) AS a FROM users";
    let error = refusal(&db, many).await;
    assert_eq!(
        error.code(),
        ErrorCode::CARDINALITY_VIOLATION,
        "{many}: {error}"
    );
    assert_eq!(error.message(), MANY_ROWS, "{many}");
}

/// A correlated SELECT-list scalar reads each user's own value. An empty
/// group reads NULL, and a count over it reads 0.
#[tokio::test]
async fn a_correlated_select_list_scalar_reads_each_outer_rows_value() {
    let db = open().await;
    let per_user = |value: &str| {
        format!(
            "SELECT u.id, (SELECT {value} WHERE t.user_id = u.id) AS v \
             FROM users u ORDER BY u.id"
        )
    };
    let top = per_user("max(t.tag) FROM tags t");
    let expected = table(&[&["u1", "gold"], &["u2", "silver"], &["u3", "NULL"]]);
    assert_eq!(rows(&db, &top).await, expected, "{top}");
    let tag = per_user("t.tag FROM tags t");
    assert_eq!(rows(&db, &tag).await, expected, "{tag}");
    let count = per_user("count(*) FROM tags t");
    let expected = table(&[&["u1", "1"], &["u2", "1"], &["u3", "0"]]);
    assert_eq!(rows(&db, &count).await, expected, "{count}");

    let largest = "SELECT u.id, (SELECT max(o.amount) FROM orders o WHERE o.cust_id = u.id) \
                   AS m FROM users u ORDER BY u.id";
    let expected = table(&[&["u1", "30"], &["u2", "20"], &["u3", "7"]]);
    assert_eq!(rows(&db, largest).await, expected, "{largest}");

    // u1 has two orders. WHERE keeps only u3, whose one order is 7.
    let sub = "(SELECT o.amount FROM orders o WHERE o.cust_id = u.id)";
    let kept = format!("SELECT u.id, {sub} AS a FROM users u WHERE u.id = 'u3'");
    assert_eq!(rows(&db, &kept).await, table(&[&["u3", "7"]]), "{kept}");
    let every = format!("SELECT u.id, {sub} AS a FROM users u");
    assert_eq!(
        refusal_code(&db, &every).await,
        ErrorCode::CARDINALITY_VIOLATION,
        "{every}"
    );
}

/// The scalar inside a wider expression, sorted by its alias and by its
/// position.
#[tokio::test]
async fn a_select_list_scalar_inside_an_expression_sorts_by_alias_and_position() {
    let db = open().await;
    let select = "SELECT u.id, 1 + (SELECT max(o.amount) FROM orders o \
                  WHERE o.cust_id = u.id) AS x FROM users u";
    let ascending = format!("{select} ORDER BY x");
    let expected = table(&[&["u3", "8"], &["u2", "21"], &["u1", "31"]]);
    assert_eq!(rows(&db, &ascending).await, expected, "{ascending}");
    let descending = format!("{select} ORDER BY 2 DESC");
    let expected = table(&[&["u1", "31"], &["u2", "21"], &["u3", "8"]]);
    assert_eq!(rows(&db, &descending).await, expected, "{descending}");
}

/// Under GROUP BY the scalar evaluates once per group, after the aggregate,
/// and reads the grouped column. An ungrouped outer column is a grouping
/// error.
#[tokio::test]
async fn a_select_list_scalar_evaluates_once_per_group() {
    let db = open().await;
    let names = "SELECT o.cust_id, (SELECT u.name FROM users u WHERE u.id = o.cust_id) \
                 AS name FROM orders o GROUP BY o.cust_id ORDER BY o.cust_id";
    let expected = table(&[&["u1", "ann"], &["u2", "bob"], &["u3", "cy"]]);
    assert_eq!(rows(&db, names).await, expected, "{names}");
    assert_eq!(
        sql(&db, names).await.columns,
        ["cust_id", "name"],
        "{names}"
    );

    // u3 has no tag. The sort reads the scalar's alias, then the key.
    let tagged = "SELECT o.cust_id, sum(o.amount) AS s, \
                  (SELECT count(*) FROM tags t WHERE t.user_id = o.cust_id) AS n \
                  FROM orders o GROUP BY o.cust_id ORDER BY n, o.cust_id";
    let expected = table(&[&["u3", "7", "0"], &["u1", "40", "1"], &["u2", "25", "1"]]);
    assert_eq!(rows(&db, tagged).await, expected, "{tagged}");

    let ungrouped = "SELECT o.cust_id, (SELECT u.name FROM users u WHERE u.id = o.k) \
                     FROM orders o GROUP BY o.cust_id";
    let error = refusal(&db, ungrouped).await;
    assert_eq!(error.code(), ErrorCode::BAD_REQUEST, "{ungrouped}: {error}");
    assert!(error.message().contains(UNGROUPED), "{ungrouped}: {error}");
}

/// An aggregate with no GROUP BY keeps its one row beside the scalar. A
/// scalar that reads an outer column beside it is a grouping error.
#[tokio::test]
async fn a_select_list_scalar_sits_beside_an_ungrouped_aggregate() {
    let db = open().await;
    let query = "SELECT count(*), (SELECT max(amount) FROM orders) FROM users";
    assert_eq!(rows(&db, query).await, table(&[&["3", "30"]]), "{query}");

    let correlated = "SELECT count(*), \
                      (SELECT max(o.amount) FROM orders o WHERE o.cust_id = u.id) FROM users u";
    let error = refusal(&db, correlated).await;
    assert_eq!(
        error.code(),
        ErrorCode::BAD_REQUEST,
        "{correlated}: {error}"
    );
    assert!(error.message().contains(UNGROUPED), "{correlated}: {error}");
}

/// A SELECT with no FROM clause reads each scalar once. An empty subquery
/// reads NULL, and one of two or more rows is a cardinality error.
#[tokio::test]
async fn a_select_list_scalar_without_from_reads_one_row() {
    let db = open().await;
    let count = "SELECT (SELECT count(*) FROM orders)";
    assert_eq!(rows(&db, count).await, table(&[&["5"]]), "{count}");
    let plus = "SELECT (SELECT max(amount) FROM orders) + 1 AS m";
    assert_eq!(rows(&db, plus).await, table(&[&["31"]]), "{plus}");
    assert_eq!(sql(&db, plus).await.columns, ["m"], "{plus}");
    let empty = "SELECT (SELECT amount FROM orders WHERE amount > 100) AS e";
    assert_eq!(rows(&db, empty).await, table(&[&["NULL"]]), "{empty}");
    let many = "SELECT (SELECT amount FROM orders) AS a";
    assert_eq!(
        refusal_code(&db, many).await,
        ErrorCode::CARDINALITY_VIOLATION,
        "{many}"
    );
}

/// DISTINCT ON over the groups keeps the first group of each scalar value:
/// u3 has no tag, and u1 sorts before u2.
#[tokio::test]
async fn distinct_on_keeps_the_first_group_of_each_scalar_value() {
    let db = open().await;
    let query = "SELECT DISTINCT ON (s) o.cust_id, \
                 (SELECT count(*) FROM tags t WHERE t.user_id = o.cust_id) AS s \
                 FROM orders o GROUP BY o.cust_id ORDER BY s, o.cust_id";
    let expected = table(&[&["u3", "0"], &["u1", "1"]]);
    assert_eq!(rows(&db, query).await, expected, "{query}");
    assert_eq!(sql(&db, query).await.columns, ["cust_id", "s"], "{query}");
}

/// A grouped query sorts by an aggregate its SELECT list does not show. The
/// largest order is 30 for u1, 20 for u2 and 7 for u3. No column shows the
/// aggregate.
#[tokio::test]
async fn groups_sort_by_an_aggregate_the_select_list_hides() {
    let db = open().await;
    let query = "SELECT o.cust_id, (SELECT u.name FROM users u WHERE u.id = o.cust_id) \
                 AS name FROM orders o GROUP BY o.cust_id ORDER BY max(o.amount) DESC";
    let expected = table(&[&["u1", "ann"], &["u2", "bob"], &["u3", "cy"]]);
    assert_eq!(rows(&db, query).await, expected, "{query}");
    assert_eq!(
        sql(&db, query).await.columns,
        ["cust_id", "name"],
        "{query}"
    );
}

/// A grouped timeseries query sorts by an aggregate its SELECT list does
/// not show: host b peaks at 5, host a at 4.
#[tokio::test]
async fn timeseries_groups_sort_by_an_aggregate_the_select_list_hides() {
    let db = open().await;
    exec_all(
        &db,
        &[
            "CREATE TIMESERIES COLLECTION metrics (time TIMESTAMP NOT NULL, host TEXT, \
             v BIGINT)",
            "INSERT INTO metrics (time, host, v) VALUES ('2024-01-01 00:00:00', 'a', 1)",
            "INSERT INTO metrics (time, host, v) VALUES ('2024-01-01 00:01:00', 'a', 4)",
            "INSERT INTO metrics (time, host, v) VALUES ('2024-01-01 00:02:00', 'b', 3)",
            "INSERT INTO metrics (time, host, v) VALUES ('2024-01-01 00:03:00', 'b', 5)",
        ],
    )
    .await;
    let query = "SELECT host, (SELECT count(*) FROM users) AS n FROM metrics \
                 GROUP BY host ORDER BY max(v) DESC";
    assert_eq!(
        rows(&db, query).await,
        table(&[&["b", "3"], &["a", "3"]]),
        "{query}"
    );
    assert_eq!(sql(&db, query).await.columns, ["host", "n"], "{query}");
}

/// A subquery of two columns used as an expression is a syntax error.
#[tokio::test]
async fn a_two_column_scalar_subquery_is_a_syntax_error() {
    let db = open().await;
    let query = "SELECT (SELECT k, amount FROM orders) FROM users";
    let error = refusal(&db, query).await;
    assert_eq!(error.code(), ErrorCode::PLAN_ERROR, "{query}: {error}");
    assert!(error.message().contains("one column"), "{query}: {error}");
}
