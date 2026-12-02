// SPDX-License-Identifier: Apache-2.0

//! Names inside a LATERAL subquery resolve inner-first, as in PostgreSQL.
//!
//! A bare name binds to the inner relation when it declares the column,
//! else to the outer relation. A qualifier that names the inner relation
//! reads the inner rows, even when an outer relation has the same name. An
//! inner alias hides the inner collection name. A RIGHT or FULL LATERAL
//! subquery that reads the left relation through a bare name is a bad
//! request, Origin's `42P10`, also when the left relation is schemaless.
//!
//! Run with:
//!   cargo nextest run -p nodedb-lite --test sql_lateral_inner_names

use std::sync::Arc;

use nodedb_client::NodeDb;
use nodedb_lite::{NodeDbLite, PagedbStorageMem};
use nodedb_types::error::{ErrorCode, NodeDbError};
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

/// A cell as text. NULL reads as "".
fn text(cell: &Value) -> String {
    match cell {
        Value::Null => String::new(),
        Value::Integer(n) => n.to_string(),
        Value::String(s) => s.clone(),
        other => format!("{other:?}"),
    }
}

/// The rows `query` returns, each as its cell texts, in result order.
async fn rows(db: &Db, query: &str) -> Vec<Vec<String>> {
    db.execute_sql(query, &[])
        .await
        .unwrap_or_else(|e| panic!("{query}: {e}"))
        .rows
        .iter()
        .map(|row| row.iter().map(text).collect())
        .collect()
}

fn row(cells: &[&str]) -> Vec<String> {
    cells.iter().map(|c| c.to_string()).collect()
}

/// The error `query` fails with.
async fn failure(db: &Db, query: &str) -> NodeDbError {
    db.execute_sql(query, &[])
        .await
        .err()
        .unwrap_or_else(|| panic!("{query}: the statement must fail"))
}

/// `lio_users (id, target)` and `lio_orders (k, cust_id, amount, target)`.
/// The inner relation declares `target` too.
async fn seed_targets(db: &Db) {
    exec_all(
        db,
        &[
            "CREATE COLLECTION lio_users (id TEXT PRIMARY KEY, target INT) \
             WITH (engine='document_strict')",
            "CREATE COLLECTION lio_orders (k TEXT PRIMARY KEY, cust_id TEXT, amount INT, \
             target INT) WITH (engine='document_strict')",
            "INSERT INTO lio_users (id, target) VALUES ('u1', 12)",
            "INSERT INTO lio_users (id, target) VALUES ('u2', 92)",
            "INSERT INTO lio_orders (k, cust_id, amount, target) VALUES ('o1', 'u1', 30, 0)",
            "INSERT INTO lio_orders (k, cust_id, amount, target) VALUES ('o2', 'u1', 10, 100)",
            "INSERT INTO lio_orders (k, cust_id, amount, target) VALUES ('o3', 'u1', 15, 50)",
            "INSERT INTO lio_orders (k, cust_id, amount, target) VALUES ('o5', 'u2', 99, 99)",
            "INSERT INTO lio_orders (k, cust_id, amount, target) VALUES ('o4', 'u2', 90, 200)",
        ],
    )
    .await;
}

/// A bare name in the inner ORDER BY binds inner-first, as in PostgreSQL:
/// to the inner relation when it declares the column, else to the outer
/// relation. A bare key naming an inner alias sorts by the aliased column.
#[tokio::test]
async fn a_bare_inner_sort_key_binds_inner_first() {
    let db = open().await;
    seed_targets(&db).await;
    exec_all(
        &db,
        &[
            "CREATE COLLECTION lio_items (k TEXT PRIMARY KEY, cust_id TEXT, amount INT) \
             WITH (engine='document_strict')",
            "INSERT INTO lio_items (k, cust_id, amount) VALUES ('i1', 'u1', 30)",
            "INSERT INTO lio_items (k, cust_id, amount) VALUES ('i2', 'u1', 10)",
            "INSERT INTO lio_items (k, cust_id, amount) VALUES ('i3', 'u1', 15)",
            "INSERT INTO lio_items (k, cust_id, amount) VALUES ('i5', 'u2', 99)",
            "INSERT INTO lio_items (k, cust_id, amount) VALUES ('i4', 'u2', 90)",
        ],
    )
    .await;

    // `lio_items` has no `target`, so the bare name reads the outer row.
    for lateral in [
        "WHERE i.cust_id = u.id ORDER BY abs(amount - target) LIMIT 1",
        "WHERE i.amount > 0 AND i.cust_id = u.id ORDER BY abs(i.amount - target) LIMIT 1",
    ] {
        let query = format!(
            "SELECT u.id, x.amount FROM lio_users u, LATERAL (SELECT i.amount \
             FROM lio_items i {lateral}) x ORDER BY u.id"
        );
        assert_eq!(
            rows(&db, &query).await,
            vec![row(&["u1", "10"]), row(&["u2", "90"])],
            "{query}"
        );
    }
    let looped = "SELECT u.id, x.amount FROM lio_users u JOIN LATERAL (SELECT i.amount \
                  FROM lio_items i WHERE i.amount > 0 ORDER BY abs(amount - target) \
                  LIMIT 1) x ON true ORDER BY u.id";
    assert_eq!(
        rows(&db, looped).await,
        vec![row(&["u1", "10"]), row(&["u2", "90"])],
        "{looped}"
    );

    // `lio_orders` declares `target`, so the bare name reads the inner row.
    let inner = "SELECT u.id, x.amount FROM lio_users u, LATERAL (SELECT o.amount \
                 FROM lio_orders o WHERE o.cust_id = u.id ORDER BY abs(amount - target) \
                 LIMIT 1) x ORDER BY u.id";
    assert_eq!(
        rows(&db, inner).await,
        vec![row(&["u1", "30"]), row(&["u2", "99"])],
        "{inner}"
    );

    // A bare key naming an inner alias sorts by the column it renames.
    let alias = "SELECT u.id, x.a FROM lio_users u, LATERAL (SELECT o.amount AS a \
                 FROM lio_orders o WHERE o.cust_id = u.id ORDER BY a LIMIT 1) x \
                 ORDER BY u.id";
    assert_eq!(
        rows(&db, alias).await,
        vec![row(&["u1", "10"]), row(&["u2", "90"])],
        "{alias}"
    );
}

/// An inner relation with the outer relation's name hides it, as in
/// PostgreSQL: its qualifier reads the inner rows. An inner relation under
/// another alias leaves the outer name free, so that name reads the outer row.
#[tokio::test]
async fn an_inner_relation_named_like_the_outer_one_reads_its_own_rows() {
    let db = open().await;
    exec_all(
        &db,
        &[
            "CREATE COLLECTION lio_shadow (id TEXT PRIMARY KEY, k INT) \
             WITH (engine='document_strict')",
            "INSERT INTO lio_shadow (id, k) VALUES ('b', 2)",
            "INSERT INTO lio_shadow (id, k) VALUES ('c', 3)",
            "INSERT INTO lio_shadow (id, k) VALUES ('a', 1)",
        ],
    )
    .await;

    // `lio_shadow.k` inside the subquery is the inner row's `k`, so every
    // outer row joins the one inner row with k = 1.
    let shadowed = "SELECT lio_shadow.id, s.id FROM lio_shadow, LATERAL (SELECT * \
                    FROM lio_shadow WHERE lio_shadow.k = 1) s ORDER BY lio_shadow.id";
    assert_eq!(
        rows(&db, shadowed).await,
        vec![row(&["a", "a"]), row(&["b", "a"]), row(&["c", "a"])],
        "{shadowed}"
    );

    // `t` names only the outer relation, so `t.k` reads each outer row.
    let aliased = "SELECT t.id, s.id FROM lio_shadow t, LATERAL (SELECT u.id FROM \
                   lio_shadow u WHERE u.k > t.k ORDER BY u.k LIMIT 1) s ORDER BY t.id";
    assert_eq!(
        rows(&db, aliased).await,
        vec![row(&["a", "b"]), row(&["b", "c"])],
        "{aliased}"
    );

    // An expression over a qualified inner column next to an outer column
    // filters each outer row's inner rows by the inner value.
    let expression = "SELECT t.id, s.id FROM lio_shadow t, LATERAL (SELECT u.id FROM \
                      lio_shadow u WHERE abs(u.k - 2) >= 1 AND u.k <> t.k) s \
                      ORDER BY t.id, s.id";
    assert_eq!(
        rows(&db, expression).await,
        vec![
            row(&["a", "c"]),
            row(&["b", "a"]),
            row(&["b", "c"]),
            row(&["c", "a"]),
        ],
        "{expression}"
    );
}

/// A bare name the strict inner relation lacks binds to the left relation,
/// even when that relation is schemaless and declares no column. A RIGHT or
/// FULL LATERAL cannot read its left side, so the statement is refused.
#[tokio::test]
async fn a_correlated_right_or_full_lateral_bare_name_over_a_schemaless_left_is_refused() {
    let db = open().await;
    exec_all(
        &db,
        &[
            "CREATE COLLECTION lio_loose",
            "INSERT INTO lio_loose (id, name) VALUES ('l1', 'ann')",
            "CREATE COLLECTION lio_named (k TEXT PRIMARY KEY, title TEXT, amount INT) \
             WITH (engine='document_strict')",
            "INSERT INTO lio_named (k, title, amount) VALUES ('n1', 'ann', 3)",
        ],
    )
    .await;
    for kind in ["RIGHT", "FULL"] {
        let query = format!(
            "SELECT * FROM lio_loose l {kind} JOIN LATERAL (SELECT b.amount FROM lio_named b \
             WHERE b.title = name) s ON true"
        );
        let error = failure(&db, &query).await;
        assert_eq!(error.code(), ErrorCode::BAD_REQUEST, "{query}: {error}");
        assert_eq!(
            error.message(),
            "invalid reference to FROM-clause entry for table \"l\"",
            "{query}"
        );
    }
}
