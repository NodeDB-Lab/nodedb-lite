// SPDX-License-Identifier: Apache-2.0

//! A correlated subquery in the ON clause of a LEFT JOIN LATERAL.
//!
//! Covers a correlated scalar per merged row, its NULL for a key with no
//! row, the `count` empty-group value, the cardinality error per key a
//! merged row reads, and correlated IN and NOT IN with their NULL rules
//! within each group. Every expected value is the PostgreSQL result.

use std::sync::Arc;

use nodedb_client::NodeDb;
use nodedb_lite::{NodeDbLite, PagedbStorageMem};
use nodedb_types::error::ErrorCode;
use nodedb_types::result::QueryResult;
use nodedb_types::value::Value;

/// `users (id, name)`, `orders (k, cust_id, amount)`, `tags (t, user_id,
/// tag)` and `marks (mk, user_id, v)` as strict collections. u1 has marks
/// 30 and 11, u2 has a NULL mark, and u3 has 20.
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
        "CREATE COLLECTION marks (mk TEXT NOT NULL PRIMARY KEY, user_id TEXT, v BIGINT) \
         WITH storage = 'strict'",
        "INSERT INTO users (id, name) VALUES ('u1', 'ann'), ('u2', 'bob'), ('u3', 'cy')",
        "INSERT INTO orders (k, cust_id, amount) VALUES ('o1', 'u1', 10)",
        "INSERT INTO orders (k, cust_id, amount) VALUES ('o2', 'u1', 30)",
        "INSERT INTO orders (k, cust_id, amount) VALUES ('o3', 'u2', 20)",
        "INSERT INTO orders (k, cust_id, amount) VALUES ('o4', 'u2', 5)",
        "INSERT INTO orders (k, cust_id, amount) VALUES ('o5', 'u3', 7)",
        "INSERT INTO tags (t, user_id, tag) VALUES ('t1', 'u1', 'gold'), ('t2', 'u2', 'silver')",
        "INSERT INTO marks (mk, user_id, v) VALUES ('m1', 'u1', 30)",
        "INSERT INTO marks (mk, user_id, v) VALUES ('m2', 'u2', NULL)",
        "INSERT INTO marks (mk, user_id, v) VALUES ('m3', 'u3', 20)",
        "INSERT INTO marks (mk, user_id, v) VALUES ('m4', 'u1', 11)",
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
/// Each user's marks, every column.
const MARKS: &str = "LATERAL (SELECT m.mk, m.v FROM marks m WHERE m.user_id = u.id) y";

/// `SELECT u.id, x.amount` over `join` of `lateral` on `on`.
fn select(join: &str, lateral: &str, on: &str) -> String {
    format!("SELECT u.id, x.amount FROM users u {join} {lateral} ON {on}")
}

/// `SELECT u.id, y.mk` over a LEFT JOIN of `MARKS` on `on`. A passing row
/// shows its mark, a null-extended row shows none.
fn select_marks(on: &str) -> String {
    format!("SELECT u.id, y.mk FROM users u LEFT JOIN {MARKS} ON {on}")
}

/// The `(user, cell)` pairs of `query`, sorted. `None` is a NULL cell.
async fn pairs(db: &NodeDbLite<PagedbStorageMem>, query: &str) -> Vec<(String, Option<String>)> {
    let result = sql(db, query).await;
    let mut out: Vec<(String, Option<String>)> = result
        .rows
        .iter()
        .map(|row| {
            let user = match &row[0] {
                Value::String(s) => s.clone(),
                other => panic!("{query}: user cell holds {other:?}"),
            };
            let cell = match &row[1] {
                Value::Integer(n) => Some(n.to_string()),
                Value::String(s) => Some(s.clone()),
                Value::Null => None,
                other => panic!("{query}: second cell holds {other:?}"),
            };
            (user, cell)
        })
        .collect();
    out.sort();
    out
}

/// `cells` as sorted `(user, cell)` pairs. An empty cell is NULL.
fn table(cells: &[(&str, &str)]) -> Vec<(String, Option<String>)> {
    let mut out: Vec<(String, Option<String>)> = cells
        .iter()
        .map(|(user, cell)| {
            let cell = (!cell.is_empty()).then(|| cell.to_string());
            (user.to_string(), cell)
        })
        .collect();
    out.sort();
    out
}

#[tokio::test]
async fn a_correlated_scalar_compares_each_row_with_its_own_value() {
    let db = open().await;

    // The largest orders are 30 for u1, 20 for u2 and 7 for u3.
    let below_own_max = "x.amount < (SELECT max(o.amount) FROM orders o WHERE o.cust_id = u.id)";
    let left = select("LEFT JOIN", TOP_2, below_own_max);
    assert_eq!(
        pairs(&db, &left).await,
        table(&[("u1", "10"), ("u2", "5"), ("u3", "")]),
        "{left}"
    );
    let hashed = select("LEFT JOIN", EVERY, below_own_max);
    assert_eq!(
        pairs(&db, &hashed).await,
        table(&[("u1", "10"), ("u2", "5"), ("u3", "")]),
        "{hashed}"
    );
    let inner = select("JOIN", TOP_2, below_own_max);
    assert_eq!(
        pairs(&db, &inner).await,
        table(&[("u1", "10"), ("u2", "5")]),
        "{inner}"
    );
}

#[tokio::test]
async fn a_correlated_scalar_with_no_row_for_its_key_is_null() {
    let db = open().await;

    // Below 10, u1 has no order, u2 has 5 and u3 has 7. A NULL value makes
    // the comparison unknown, so u1 is null-extended.
    let above_small_max = "x.amount > (SELECT max(o.amount) FROM orders o \
                           WHERE o.cust_id = u.id AND o.amount < 10)";
    let left = select("LEFT JOIN", TOP_2, above_small_max);
    assert_eq!(
        pairs(&db, &left).await,
        table(&[("u1", ""), ("u2", "20"), ("u3", "")]),
        "{left}"
    );
}

#[tokio::test]
async fn a_correlated_count_with_no_row_for_its_key_is_zero() {
    let db = open().await;

    // u1 and u2 have one tag each. u3 has none, so its count is 0, never NULL.
    let tag_count = "(SELECT count(*) FROM tags g WHERE g.user_id = u.id)";
    let above = select("LEFT JOIN", TOP_2, &format!("x.amount > {tag_count}"));
    assert_eq!(
        pairs(&db, &above).await,
        table(&[
            ("u1", "10"),
            ("u1", "30"),
            ("u2", "5"),
            ("u2", "20"),
            ("u3", "7"),
        ]),
        "{above}"
    );
    let untagged = select("LEFT JOIN", TOP_2, &format!("{tag_count} = 0"));
    assert_eq!(
        pairs(&db, &untagged).await,
        table(&[("u1", ""), ("u2", ""), ("u3", "7")]),
        "{untagged}"
    );
}

#[tokio::test]
async fn a_correlated_scalar_of_several_rows_fails_only_for_a_key_a_row_reads() {
    let db = open().await;

    // u1 has two orders, and its merged rows read them.
    let every_own = "x.amount < (SELECT o.amount FROM orders o WHERE o.cust_id = u.id)";
    let left = select("LEFT JOIN", TOP_2, every_own);
    let error = db
        .execute_sql(&left, &[])
        .await
        .expect_err("u1's scalar subquery returns two rows");
    assert_eq!(
        error.code(),
        ErrorCode::CARDINALITY_VIOLATION,
        "{left}: {error}"
    );
    assert_eq!(
        error.message(),
        "more than one row returned by a subquery used as an expression",
        "{left}"
    );

    // No user's name is a customer id, so no merged row reads u1's two
    // orders. Every value is NULL, and every outer row is null-extended.
    let by_name = "x.amount < (SELECT o.amount FROM orders o WHERE o.cust_id = u.name)";
    let left = select("LEFT JOIN", TOP_2, by_name);
    assert_eq!(
        pairs(&db, &left).await,
        table(&[("u1", ""), ("u2", ""), ("u3", "")]),
        "{left}"
    );
}

#[tokio::test]
async fn a_correlated_in_matches_within_the_outer_rows_group() {
    let db = open().await;

    // u1's marks hold 30. u2's one mark is NULL. u3's mark 20 is u2's order,
    // never u3's.
    let own_mark = "x.amount IN (SELECT m.v FROM marks m WHERE m.user_id = u.id)";
    let left = select("LEFT JOIN", TOP_2, own_mark);
    assert_eq!(
        pairs(&db, &left).await,
        table(&[("u1", "30"), ("u2", ""), ("u3", "")]),
        "{left}"
    );
}

#[tokio::test]
async fn a_correlated_not_in_applies_its_null_rules_per_group() {
    let db = open().await;

    // Above 15, u1 has 30, u2 has 20 and u3 has none. An empty group passes.
    let not_big = "x.amount NOT IN (SELECT o.amount FROM orders o \
                   WHERE o.cust_id = u.id AND o.amount > 15)";
    let left = select("LEFT JOIN", TOP_2, not_big);
    assert_eq!(
        pairs(&db, &left).await,
        table(&[("u1", "10"), ("u2", "5"), ("u3", "7")]),
        "{left}"
    );

    // u2's group holds a NULL, so it rejects both of u2's rows. u3's group
    // holds 20, which is no order of u3.
    let not_own_mark = "x.amount NOT IN (SELECT m.v FROM marks m WHERE m.user_id = u.id)";
    let left = select("LEFT JOIN", TOP_2, not_own_mark);
    assert_eq!(
        pairs(&db, &left).await,
        table(&[("u1", "10"), ("u2", ""), ("u3", "7")]),
        "{left}"
    );

    // u2's mark value is NULL. Its group of orders is not empty, so the
    // NULL probe rejects the row. u1's m1 is 30, one of u1's orders.
    let not_own_order = "y.v NOT IN (SELECT o.amount FROM orders o WHERE o.cust_id = u.id)";
    let query = select_marks(not_own_order);
    assert_eq!(
        pairs(&db, &query).await,
        table(&[("u1", "m4"), ("u2", ""), ("u3", "m3")]),
        "{query}"
    );

    // Above 25, only u1 has an order. u2's NULL probe meets an empty group
    // and passes.
    let not_own_big =
        "y.v NOT IN (SELECT o.amount FROM orders o WHERE o.cust_id = u.id AND o.amount > 25)";
    let query = select_marks(not_own_big);
    assert_eq!(
        pairs(&db, &query).await,
        table(&[("u1", "m4"), ("u2", "m2"), ("u3", "m3")]),
        "{query}"
    );
}
