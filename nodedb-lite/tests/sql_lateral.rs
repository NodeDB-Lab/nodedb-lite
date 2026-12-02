// SPDX-License-Identifier: Apache-2.0

//! The columns a LATERAL subquery exposes.
//!
//! The inner SELECT list names the lateral relation's columns: `x.*` lists
//! them and no other. The correlation and the join keys read the stored
//! inner fields, so a key outside the list still matches. An inner ORDER BY
//! can sort by an expression. The outer clauses apply to the joined rows.
//! A RIGHT or FULL LATERAL subquery that reads a left relation is refused.

use std::collections::BTreeSet;
use std::sync::Arc;

use nodedb_client::NodeDb;
use nodedb_lite::{NodeDbLite, PagedbStorageMem};
use nodedb_types::result::QueryResult;
use nodedb_types::value::Value;

async fn open() -> Arc<NodeDbLite<PagedbStorageMem>> {
    let storage = PagedbStorageMem::open_in_memory().await.expect("storage");
    let db = NodeDbLite::open(storage).await.expect("open");
    for statement in [
        "CREATE COLLECTION users",
        "CREATE COLLECTION orders",
        "INSERT INTO users (id, name, floor) VALUES ('u1', 'ana', 15), ('u2', 'bo', 0)",
        "INSERT INTO orders (id, cust_id, amount) VALUES \
         ('o1', 'u1', 10), ('o2', 'u1', 30), ('o3', 'u1', 20), ('o4', 'u2', 5)",
    ] {
        sql(&db, statement).await;
    }
    db
}

async fn sql(db: &NodeDbLite<PagedbStorageMem>, query: &str) -> QueryResult {
    db.execute_sql(query, &[])
        .await
        .unwrap_or_else(|e| panic!("{query}: {e}"))
}

/// The result's column names with any qualifier removed.
fn bare_columns(result: &QueryResult) -> BTreeSet<&str> {
    result
        .columns
        .iter()
        .map(|column| column.rsplit('.').next().unwrap_or(column))
        .collect()
}

/// The integer values of `column`, sorted.
fn integers(result: &QueryResult, column: &str) -> Vec<i64> {
    let index = result
        .columns
        .iter()
        .position(|c| c == column || c.ends_with(&format!(".{column}")))
        .unwrap_or_else(|| panic!("column {column} missing from {:?}", result.columns));
    let mut values: Vec<i64> = result
        .rows
        .iter()
        .map(|row| match &row[index] {
            Value::Integer(n) => *n,
            other => panic!("{column} holds {other:?}"),
        })
        .collect();
    values.sort_unstable();
    values
}

#[tokio::test]
async fn a_top_k_star_lists_only_the_inner_select_list() {
    let db = open().await;
    let result = sql(
        &db,
        "SELECT x.* FROM users u, LATERAL (\
             SELECT o.amount FROM orders o WHERE o.cust_id = u.id \
             ORDER BY o.amount DESC LIMIT 2\
         ) x",
    )
    .await;
    assert_eq!(bare_columns(&result), BTreeSet::from(["amount"]));
    assert_eq!(integers(&result, "amount"), vec![5, 20, 30]);
}

#[tokio::test]
async fn a_top_k_renamed_inner_column_reads_under_its_alias() {
    let db = open().await;
    let result = sql(
        &db,
        "SELECT u.name, x.total FROM users u, LATERAL (\
             SELECT o.amount AS total FROM orders o WHERE o.cust_id = u.id \
             ORDER BY o.amount DESC LIMIT 1\
         ) x",
    )
    .await;
    assert_eq!(integers(&result, "total"), vec![5, 30]);
}

#[tokio::test]
async fn a_top_k_inner_order_by_sorts_by_an_expression() {
    let db = open().await;
    let result = sql(
        &db,
        "SELECT x.amount FROM users u, LATERAL (\
             SELECT o.amount FROM orders o WHERE o.cust_id = u.id \
             ORDER BY o.amount * -1 LIMIT 1\
         ) x WHERE u.id = 'u1'",
    )
    .await;
    // u1 keeps its largest amount.
    assert_eq!(integers(&result, "amount"), vec![30]);
}

/// With no LIMIT the planner rewrites the LATERAL as a hash join. Its join
/// key `cust_id` is outside the inner SELECT list.
#[tokio::test]
async fn a_join_rewrite_matches_on_a_key_outside_the_inner_list() {
    let db = open().await;
    let result = sql(
        &db,
        "SELECT u.name, x.amount FROM users u, LATERAL (\
             SELECT o.amount FROM orders o WHERE o.cust_id = u.id\
         ) x",
    )
    .await;
    assert_eq!(integers(&result, "amount"), vec![5, 10, 20, 30]);
}

#[tokio::test]
async fn a_join_rewrite_star_lists_only_the_inner_select_list() {
    let db = open().await;
    let result = sql(
        &db,
        "SELECT x.* FROM users u, LATERAL (\
             SELECT o.amount FROM orders o WHERE o.cust_id = u.id\
         ) x",
    )
    .await;
    assert_eq!(bare_columns(&result), BTreeSet::from(["amount"]));
    assert_eq!(integers(&result, "amount"), vec![5, 10, 20, 30]);
}

#[tokio::test]
async fn a_qualified_star_beside_a_named_column_keeps_both() {
    let db = open().await;
    let result = sql(
        &db,
        "SELECT u.name, x.* FROM users u, LATERAL (\
             SELECT o.amount FROM orders o WHERE o.cust_id = u.id\
         ) x",
    )
    .await;
    assert_eq!(bare_columns(&result), BTreeSet::from(["amount", "name"]));
    assert_eq!(result.rows.len(), 4);
}

/// A non-equality correlation runs as a nested loop. Each outer row keeps
/// only the inner rows above its own floor.
#[tokio::test]
async fn a_nested_loop_reads_each_outer_rows_bound() {
    let db = open().await;
    let result = sql(
        &db,
        "SELECT u.name, x.amount FROM users u, LATERAL (\
             SELECT o.amount FROM orders o WHERE o.cust_id = u.id AND o.amount > u.floor\
         ) x",
    )
    .await;
    assert_eq!(integers(&result, "amount"), vec![5, 20, 30]);
}

/// An evaluated inner entry evaluates per inner row, under its alias.
#[tokio::test]
async fn an_evaluated_inner_entry_reads_under_its_alias() {
    let db = open().await;
    let top_k = sql(
        &db,
        "SELECT x.twice FROM users u, LATERAL (\
             SELECT o.amount * 2 AS twice FROM orders o WHERE o.cust_id = u.id \
             ORDER BY o.amount DESC LIMIT 1\
         ) x",
    )
    .await;
    assert_eq!(integers(&top_k, "twice"), vec![10, 60]);
    let joined = sql(
        &db,
        "SELECT x.twice FROM users u, LATERAL (\
             SELECT o.amount * 2 AS twice FROM orders o WHERE o.cust_id = u.id\
         ) x",
    )
    .await;
    assert_eq!(integers(&joined, "twice"), vec![10, 20, 40, 60]);
}

/// A nested loop sorts and cuts each outer row's matches.
#[tokio::test]
async fn a_nested_loop_limit_applies_per_outer_row() {
    let db = open().await;
    let result = sql(
        &db,
        "SELECT u.name, x.amount FROM users u, LATERAL (\
             SELECT o.amount FROM orders o WHERE o.cust_id = u.id AND o.amount > u.floor \
             ORDER BY o.amount ASC LIMIT 1\
         ) x",
    )
    .await;
    // u1 keeps 20, the smallest above its floor 15. u2 keeps 5.
    assert_eq!(integers(&result, "amount"), vec![5, 20]);
}

/// A bare inner ORDER BY key that names an evaluated entry sorts by it.
#[tokio::test]
async fn an_inner_order_by_names_an_evaluated_alias() {
    let db = open().await;
    let result = sql(
        &db,
        "SELECT x.neg FROM users u, LATERAL (\
             SELECT o.amount * -1 AS neg FROM orders o WHERE o.cust_id = u.id \
             ORDER BY neg LIMIT 1\
         ) x",
    )
    .await;
    assert_eq!(integers(&result, "neg"), vec![-30, -5]);
}

/// The outer ORDER BY and LIMIT apply to the joined rows.
#[tokio::test]
async fn the_outer_order_by_and_limit_cut_the_joined_rows() {
    let db = open().await;
    let result = sql(
        &db,
        "SELECT u.name, x.amount FROM users u, LATERAL (\
             SELECT o.amount FROM orders o WHERE o.cust_id = u.id \
             ORDER BY o.amount DESC LIMIT 2\
         ) x ORDER BY x.amount ASC LIMIT 2",
    )
    .await;
    assert_eq!(integers(&result, "amount"), vec![5, 20]);
    assert_eq!(result.rows.len(), 2);
}

/// GROUP BY groups the joined rows.
#[tokio::test]
async fn group_by_aggregates_the_joined_rows() {
    let db = open().await;
    let result = sql(
        &db,
        "SELECT u.name, SUM(x.amount) AS total FROM users u, LATERAL (\
             SELECT o.amount FROM orders o WHERE o.cust_id = u.id\
         ) x GROUP BY u.name",
    )
    .await;
    assert_eq!(integers(&result, "total"), vec![5, 60]);
}

/// DISTINCT removes duplicate joined rows.
#[tokio::test]
async fn distinct_removes_duplicate_joined_rows() {
    let db = open().await;
    let result = sql(
        &db,
        "SELECT DISTINCT u.name FROM users u, LATERAL (\
             SELECT o.amount FROM orders o WHERE o.cust_id = u.id\
         ) x",
    )
    .await;
    assert_eq!(bare_columns(&result), BTreeSet::from(["name"]));
    assert_eq!(result.rows.len(), 2);
}

/// A WHERE conjunct over the lateral relation filters the joined rows. An
/// outer-only conjunct filters the outer rows.
#[tokio::test]
async fn a_where_conjunct_over_the_lateral_relation_filters_the_joined_rows() {
    let db = open().await;
    let result = sql(
        &db,
        "SELECT x.amount, x.amount * 2 AS twice FROM users u, LATERAL (\
             SELECT o.amount FROM orders o WHERE o.cust_id = u.id \
             ORDER BY o.amount DESC LIMIT 2\
         ) x WHERE u.id = 'u1' AND x.amount > 25",
    )
    .await;
    assert_eq!(integers(&result, "amount"), vec![30]);
    assert_eq!(integers(&result, "twice"), vec![60]);
}

/// The ON predicate of `JOIN LATERAL` drops each merged row that fails it.
#[tokio::test]
async fn a_join_lateral_on_predicate_filters_the_merged_rows() {
    let db = open().await;
    let result = sql(
        &db,
        "SELECT u.name, x.amount FROM users u JOIN LATERAL (\
             SELECT o.amount FROM orders o WHERE o.cust_id = u.id \
             ORDER BY o.amount DESC LIMIT 2\
         ) x ON x.amount > 25",
    )
    .await;
    assert_eq!(integers(&result, "amount"), vec![30]);
}

/// An outer ORDER BY expression reads the merged rows by qualifier.
#[tokio::test]
async fn an_outer_order_by_expression_reads_the_joined_rows() {
    let db = open().await;
    let result = sql(
        &db,
        "SELECT x.amount FROM users u, LATERAL (\
             SELECT o.amount FROM orders o WHERE o.cust_id = u.id \
             ORDER BY o.amount DESC LIMIT 2\
         ) x ORDER BY x.amount * -1 LIMIT 1",
    )
    .await;
    assert_eq!(integers(&result, "amount"), vec![30]);
}

/// With no LIMIT, a renamed inner entry reads under its alias. The planner
/// applies the SELECT list to the joined rows.
#[tokio::test]
async fn a_join_rewrite_renamed_inner_entry_reads_under_its_alias() {
    let db = open().await;
    let result = sql(
        &db,
        "SELECT u.name, x.total FROM users u, LATERAL (\
             SELECT o.amount AS total FROM orders o WHERE o.cust_id = u.id\
         ) x",
    )
    .await;
    assert_eq!(integers(&result, "total"), vec![5, 10, 20, 30]);
    assert_eq!(bare_columns(&result), BTreeSet::from(["name", "total"]));
}

/// A positional ORDER BY sorts the joined rows by that SELECT item.
#[tokio::test]
async fn a_positional_order_by_sorts_the_joined_rows() {
    let db = open().await;
    let result = sql(
        &db,
        "SELECT u.name, x.amount FROM users u, LATERAL (\
             SELECT o.amount FROM orders o WHERE o.cust_id = u.id\
         ) x ORDER BY 2 DESC LIMIT 2",
    )
    .await;
    let index = result
        .columns
        .iter()
        .position(|c| c == "amount" || c.ends_with(".amount"))
        .unwrap_or_else(|| panic!("amount missing from {:?}", result.columns));
    let amounts: Vec<&Value> = result.rows.iter().map(|row| &row[index]).collect();
    assert_eq!(amounts, vec![&Value::Integer(30), &Value::Integer(20)]);
}

/// An inner ORDER BY key reads the outer row's value. With `u.floor` read as
/// NULL every key ties, and u1 would keep its first stored order instead.
#[tokio::test]
async fn an_inner_order_by_reads_an_outer_column() {
    let db = open().await;
    let top_k = sql(
        &db,
        "SELECT x.amount FROM users u, LATERAL (\
             SELECT o.amount FROM orders o WHERE o.cust_id = u.id \
             ORDER BY o.amount * (u.floor - 10) DESC LIMIT 1\
         ) x",
    )
    .await;
    // u1 scales by 5 and keeps its largest, 30. u2 holds only 5.
    assert_eq!(integers(&top_k, "amount"), vec![5, 30]);
    let looped = sql(
        &db,
        "SELECT x.amount FROM users u, LATERAL (\
             SELECT o.amount FROM orders o WHERE o.cust_id = u.id AND o.amount > u.floor \
             ORDER BY o.amount * (u.floor - 10) ASC LIMIT 1\
         ) x",
    )
    .await;
    // u1 keeps 20, the smaller of 30 and 20 above its floor.
    assert_eq!(integers(&looped, "amount"), vec![5, 20]);
}

/// `ljs_users (id, name)`, `ljs_orders (k, cust_id, amount)` and
/// `ljs_tags (t, user_id, tag)`, each a strict collection.
async fn open_shapes() -> Arc<NodeDbLite<PagedbStorageMem>> {
    let storage = PagedbStorageMem::open_in_memory().await.expect("storage");
    let db = NodeDbLite::open(storage).await.expect("open");
    for statement in [
        "CREATE COLLECTION ljs_users (id TEXT NOT NULL PRIMARY KEY, name TEXT) \
         WITH storage = 'strict'",
        "CREATE COLLECTION ljs_orders (k TEXT NOT NULL PRIMARY KEY, cust_id TEXT, \
         amount BIGINT) WITH storage = 'strict'",
        "CREATE COLLECTION ljs_tags (t TEXT NOT NULL PRIMARY KEY, user_id TEXT, tag TEXT) \
         WITH storage = 'strict'",
        "INSERT INTO ljs_users (id, name) VALUES ('u1', 'ann'), ('u2', 'bob'), ('u3', 'cy')",
        "INSERT INTO ljs_orders (k, cust_id, amount) VALUES ('o1', 'u1', 10), \
         ('o2', 'u1', 30), ('o3', 'u2', 20), ('o4', 'u2', 5), ('o5', 'u3', 7)",
        "INSERT INTO ljs_tags (t, user_id, tag) VALUES ('t1', 'u1', 'gold'), \
         ('t2', 'u2', 'silver')",
    ] {
        sql(&db, statement).await;
    }
    db
}

fn text(value: &str) -> Value {
    Value::String(value.into())
}

/// A RIGHT or FULL LATERAL subquery that reads no left relation joins as a
/// derived table. One that reads a left relation is refused as a bad
/// request, Origin's `42P10`, with PostgreSQL's message.
#[tokio::test]
async fn right_and_full_lateral_follow_postgres() {
    let db = open_shapes().await;
    let right = sql(
        &db,
        "SELECT u.id, x.tag FROM ljs_users u RIGHT JOIN LATERAL (SELECT t.user_id, \
         t.tag FROM ljs_tags t) x ON x.user_id = u.id ORDER BY x.tag",
    )
    .await;
    assert_eq!(
        right.rows,
        [
            vec![text("u1"), text("gold")],
            vec![text("u2"), text("silver")]
        ]
    );
    let full = sql(
        &db,
        "SELECT u.id, x.tag FROM ljs_users u FULL JOIN LATERAL (SELECT t.user_id, \
         t.tag FROM ljs_tags t) x ON x.user_id = u.id ORDER BY u.id",
    )
    .await;
    assert_eq!(
        full.rows,
        [
            vec![text("u1"), text("gold")],
            vec![text("u2"), text("silver")],
            vec![text("u3"), Value::Null]
        ]
    );

    for kind in ["RIGHT", "FULL", "FULL OUTER"] {
        for reference in ["u.id", "name"] {
            let query = format!(
                "SELECT u.id FROM ljs_users u {kind} JOIN LATERAL (SELECT o.amount FROM \
                 ljs_orders o WHERE o.cust_id = {reference}) x ON true"
            );
            let error = match db.execute_sql(&query, &[]).await {
                Ok(result) => panic!("{query}: expected a refusal, got {result:?}"),
                Err(error) => error,
            };
            assert_eq!(
                error.code(),
                nodedb_types::error::ErrorCode::BAD_REQUEST,
                "{query}: {error}"
            );
            assert_eq!(
                error.message(),
                "invalid reference to FROM-clause entry for table \"u\"",
                "{query}"
            );
        }
    }
}
