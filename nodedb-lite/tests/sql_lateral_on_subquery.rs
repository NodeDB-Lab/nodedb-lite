// SPDX-License-Identifier: Apache-2.0

//! A subquery in the ON clause of a JOIN LATERAL.
//!
//! Covers IN, NOT IN, EXISTS, NOT EXISTS and scalar subqueries under INNER
//! and LEFT LATERAL, the hash-shaped LATERAL, CROSS JOIN LATERAL, the
//! cardinality error of a multi-row scalar, and the refusal of a correlated
//! inequality inside EXISTS.

use std::sync::Arc;

use nodedb_client::NodeDb;
use nodedb_lite::{NodeDbLite, PagedbStorageMem};
use nodedb_types::error::ErrorCode;
use nodedb_types::result::QueryResult;
use nodedb_types::value::Value;

/// `users (id, name)`, `orders (k, cust_id, amount)`, `tags (t, user_id,
/// tag)` and `vals (k, v)` as strict collections. `vals` holds a NULL.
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
        "CREATE COLLECTION vals (k TEXT NOT NULL PRIMARY KEY, v BIGINT) \
         WITH storage = 'strict'",
        "INSERT INTO users (id, name) VALUES ('u1', 'ann'), ('u2', 'bob'), ('u3', 'cy')",
        "INSERT INTO orders (k, cust_id, amount) VALUES ('o1', 'u1', 10)",
        "INSERT INTO orders (k, cust_id, amount) VALUES ('o2', 'u1', 30)",
        "INSERT INTO orders (k, cust_id, amount) VALUES ('o3', 'u2', 20)",
        "INSERT INTO orders (k, cust_id, amount) VALUES ('o4', 'u2', 5)",
        "INSERT INTO orders (k, cust_id, amount) VALUES ('o5', 'u3', 7)",
        "INSERT INTO tags (t, user_id, tag) VALUES ('t1', 'u1', 'gold'), ('t2', 'u2', 'silver')",
        "INSERT INTO vals (k, v) VALUES ('v1', 30)",
        "INSERT INTO vals (k, v) VALUES ('v2', NULL)",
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

/// Each user's two largest orders: u1 has 30 and 10, u2 has 20 and 5, and
/// u3 has 7.
const TOP_2: &str = "LATERAL (SELECT o.amount FROM orders o WHERE o.cust_id = u.id \
                     ORDER BY o.amount DESC LIMIT 2) x";
/// Every order of each user. No LIMIT, so an INNER join takes the hash shape.
const EVERY: &str = "LATERAL (SELECT o.amount FROM orders o WHERE o.cust_id = u.id) x";
/// The order amounts above 15: 30 and 20.
const IN_BIG: &str = "x.amount IN (SELECT o.amount FROM orders o WHERE o.amount > 15)";
const HAS_TAG: &str = "EXISTS (SELECT 1 FROM tags g WHERE g.user_id = u.id)";

/// `SELECT u.id, x.amount` over `join` of `lateral` on `on`.
fn select(join: &str, lateral: &str, on: &str) -> String {
    format!("SELECT u.id, x.amount FROM users u {join} {lateral} ON {on}")
}

/// The `(user, amount)` pairs of `query`, sorted. `None` is a NULL amount.
async fn pairs(db: &NodeDbLite<PagedbStorageMem>, query: &str) -> Vec<(String, Option<i64>)> {
    let result = sql(db, query).await;
    let mut out: Vec<(String, Option<i64>)> = result
        .rows
        .iter()
        .map(|row| {
            let user = match &row[0] {
                Value::String(s) => s.clone(),
                other => panic!("{query}: user cell holds {other:?}"),
            };
            let amount = match &row[1] {
                Value::Integer(n) => Some(*n),
                Value::Null => None,
                other => panic!("{query}: amount cell holds {other:?}"),
            };
            (user, amount)
        })
        .collect();
    out.sort();
    out
}

/// `cells` as sorted `(user, amount)` pairs.
fn expect(cells: &[(&str, Option<i64>)]) -> Vec<(String, Option<i64>)> {
    let mut out: Vec<(String, Option<i64>)> = cells
        .iter()
        .map(|(user, amount)| (user.to_string(), *amount))
        .collect();
    out.sort();
    out
}

#[tokio::test]
async fn an_in_subquery_filters_the_lateral_rows() {
    let db = open().await;

    let inner = select("JOIN", TOP_2, IN_BIG);
    assert_eq!(
        pairs(&db, &inner).await,
        expect(&[("u1", Some(30)), ("u2", Some(20))]),
        "{inner}"
    );

    // u3's one order is 7, so its outer row is null-extended.
    let left = select("LEFT JOIN", TOP_2, IN_BIG);
    assert_eq!(
        pairs(&db, &left).await,
        expect(&[("u1", Some(30)), ("u2", Some(20)), ("u3", None)]),
        "{left}"
    );

    // A plain conjunct beside the subquery: u1's 30 fails `x.amount < 25`.
    let mixed = select("LEFT JOIN", TOP_2, &format!("x.amount < 25 AND {IN_BIG}"));
    assert_eq!(
        pairs(&db, &mixed).await,
        expect(&[("u1", None), ("u2", Some(20)), ("u3", None)]),
        "{mixed}"
    );
}

#[tokio::test]
async fn a_not_in_subquery_keeps_unmatched_rows_and_a_null_rejects_every_row() {
    let db = open().await;

    let not_in = "x.amount NOT IN (SELECT o.amount FROM orders o WHERE o.amount > 15)";
    let unmatched = expect(&[("u1", Some(10)), ("u2", Some(5)), ("u3", Some(7))]);
    for join in ["LEFT JOIN", "JOIN"] {
        let query = select(join, TOP_2, not_in);
        assert_eq!(pairs(&db, &query).await, unmatched, "{query}");
    }

    // `vals` holds 30 and NULL. `x NOT IN (30, NULL)` is never true, so no
    // merged row passes and every outer row is null-extended.
    let with_null = "x.amount NOT IN (SELECT v.v FROM vals v)";
    let left = select("LEFT JOIN", TOP_2, with_null);
    assert_eq!(
        pairs(&db, &left).await,
        expect(&[("u1", None), ("u2", None), ("u3", None)]),
        "{left}"
    );
    let inner = select("JOIN", TOP_2, with_null);
    assert!(pairs(&db, &inner).await.is_empty(), "{inner}");
}

#[tokio::test]
async fn an_exists_subquery_correlates_to_the_outer_row() {
    let db = open().await;
    let tagged = [
        ("u1", Some(10)),
        ("u1", Some(30)),
        ("u2", Some(5)),
        ("u2", Some(20)),
    ];

    let inner = select("JOIN", TOP_2, HAS_TAG);
    assert_eq!(pairs(&db, &inner).await, expect(&tagged), "{inner}");

    let left = select("LEFT JOIN", TOP_2, HAS_TAG);
    let mut with_u3 = tagged.to_vec();
    with_u3.push(("u3", None));
    assert_eq!(pairs(&db, &left).await, expect(&with_u3), "{left}");
}

#[tokio::test]
async fn a_not_exists_subquery_keeps_the_rows_of_untagged_users() {
    let db = open().await;
    let untagged = format!("NOT {HAS_TAG}");

    // u3 has no tag, so only its rows pass NOT EXISTS.
    let left = select("LEFT JOIN", TOP_2, &untagged);
    assert_eq!(
        pairs(&db, &left).await,
        expect(&[("u1", None), ("u2", None), ("u3", Some(7))]),
        "{left}"
    );
    let inner = select("JOIN", TOP_2, &untagged);
    assert_eq!(
        pairs(&db, &inner).await,
        expect(&[("u3", Some(7))]),
        "{inner}"
    );
}

#[tokio::test]
async fn a_scalar_subquery_compares_each_lateral_row() {
    let db = open().await;

    // The largest amount is 30.
    let below_max = "x.amount < (SELECT max(o.amount) FROM orders o)";
    let inner = select("JOIN", TOP_2, below_max);
    assert_eq!(
        pairs(&db, &inner).await,
        expect(&[
            ("u1", Some(10)),
            ("u2", Some(5)),
            ("u2", Some(20)),
            ("u3", Some(7)),
        ]),
        "{inner}"
    );
    let left = select("LEFT JOIN", TOP_2, below_max);
    assert_eq!(
        pairs(&db, &left).await,
        expect(&[
            ("u1", Some(10)),
            ("u2", Some(5)),
            ("u2", Some(20)),
            ("u3", Some(7)),
        ]),
        "{left}"
    );

    // o5's amount is 7. u3's one order is not above it.
    let above_o5 = "x.amount > (SELECT o.amount FROM orders o WHERE o.k = 'o5')";
    let left = select("LEFT JOIN", TOP_2, above_o5);
    assert_eq!(
        pairs(&db, &left).await,
        expect(&[
            ("u1", Some(10)),
            ("u1", Some(30)),
            ("u2", Some(20)),
            ("u3", None),
        ]),
        "{left}"
    );
}

#[tokio::test]
async fn a_scalar_subquery_of_zero_rows_is_null_and_null_extends_every_row() {
    let db = open().await;
    let empty = "x.amount > (SELECT o.amount FROM orders o WHERE o.k = 'none')";

    let left = select("LEFT JOIN", TOP_2, empty);
    assert_eq!(
        pairs(&db, &left).await,
        expect(&[("u1", None), ("u2", None), ("u3", None)]),
        "{left}"
    );
    let inner = select("JOIN", TOP_2, empty);
    assert!(pairs(&db, &inner).await.is_empty(), "{inner}");
}

#[tokio::test]
async fn a_multi_row_scalar_subquery_is_a_cardinality_violation() {
    let db = open().await;
    let every_amount = "x.amount < (SELECT o.amount FROM orders o)";
    for join in ["JOIN", "LEFT JOIN"] {
        let query = select(join, TOP_2, every_amount);
        let error = db
            .execute_sql(&query, &[])
            .await
            .expect_err("a scalar subquery of five rows");
        assert_eq!(
            error.code(),
            ErrorCode::CARDINALITY_VIOLATION,
            "{query}: {error}"
        );
        assert_eq!(
            error.message(),
            "more than one row returned by a subquery used as an expression",
            "{query}"
        );
    }
}

#[tokio::test]
async fn a_hash_shaped_lateral_tests_its_on_subquery() {
    let db = open().await;

    let inner = select("JOIN", EVERY, IN_BIG);
    assert_eq!(
        pairs(&db, &inner).await,
        expect(&[("u1", Some(30)), ("u2", Some(20))]),
        "{inner}"
    );
    let left = select("LEFT JOIN", EVERY, IN_BIG);
    assert_eq!(
        pairs(&db, &left).await,
        expect(&[("u1", Some(30)), ("u2", Some(20)), ("u3", None)]),
        "{left}"
    );
}

#[tokio::test]
async fn a_cross_join_lateral_keeps_every_lateral_row() {
    let db = open().await;
    let query = format!("SELECT u.id, x.amount FROM users u CROSS JOIN {TOP_2}");
    assert_eq!(
        pairs(&db, &query).await,
        expect(&[
            ("u1", Some(10)),
            ("u1", Some(30)),
            ("u2", Some(5)),
            ("u2", Some(20)),
            ("u3", Some(7)),
        ]),
        "{query}"
    );
}

#[tokio::test]
async fn a_correlated_inequality_inside_exists_is_a_feature_not_supported() {
    let db = open().await;
    let unequal = "EXISTS (SELECT 1 FROM tags g WHERE g.user_id > u.id)";
    for query in [
        select("LEFT JOIN", TOP_2, unequal),
        select("JOIN", TOP_2, unequal),
        format!("SELECT u.id FROM users u WHERE {unequal}"),
    ] {
        let error = db
            .execute_sql(&query, &[])
            .await
            .expect_err("a correlated inequality is refused");
        assert_eq!(error.code(), ErrorCode::SQL_NOT_ENABLED, "{query}: {error}");
        assert!(error.message().contains("inequality"), "{query}: {error}");
    }
}
