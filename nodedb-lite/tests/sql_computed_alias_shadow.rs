// SPDX-License-Identifier: Apache-2.0

//! A SELECT alias that names a stored column, and windows over the rows a
//! WHERE subquery keeps.
//!
//! OFFSET, DISTINCT ON and a window move the SELECT list into a tail that
//! reads every stored column. Each entry shows its own value under its
//! alias, never the stored column of that name, as in PostgreSQL. Each case
//! runs on a strict and a schemaless collection. A window reads only the
//! rows a WHERE subquery keeps.
//!
//! Run with:
//!   cargo nextest run -p nodedb-lite --test sql_computed_alias_shadow

use std::sync::Arc;

use nodedb_client::NodeDb;
use nodedb_lite::{NodeDbLite, PagedbStorageMem};
use nodedb_types::result::QueryResult;
use nodedb_types::value::Value;

type Db = Arc<NodeDbLite<PagedbStorageMem>>;

/// A strict and a schemaless collection holding the same `(k, grp, qty)`
/// rows. `k` is text, so a stored `k` never reads as a number.
const TABLES: [&str; 2] = ["cas_strict", "cas_free"];

async fn open() -> Db {
    let storage = PagedbStorageMem::open_in_memory().await.expect("storage");
    let db = NodeDbLite::open(storage).await.expect("open");
    for statement in [
        "CREATE COLLECTION cas_strict (k TEXT NOT NULL PRIMARY KEY, grp TEXT, qty BIGINT) \
         WITH storage = 'strict'",
        "INSERT INTO cas_strict (k, grp, qty) VALUES ('i3', 'b', 30), ('i1', 'a', 20), \
         ('i2', 'b', 10)",
        "CREATE COLLECTION cas_free",
        "INSERT INTO cas_free (id, k, grp, qty) VALUES ('d3', 'i3', 'b', 30), \
         ('d1', 'i1', 'a', 20), ('d2', 'i2', 'b', 10)",
    ] {
        sql(&db, statement).await;
    }
    db
}

async fn sql(db: &Db, query: &str) -> QueryResult {
    db.execute_sql(query, &[])
        .await
        .unwrap_or_else(|e| panic!("{query}: {e}"))
}

fn int(value: i64) -> Value {
    Value::Integer(value)
}

fn text(value: &str) -> Value {
    Value::String(value.into())
}

/// The single cell of each row `query` returns, sorted.
async fn sorted_cells(db: &Db, query: &str) -> Vec<i64> {
    let result = sql(db, query).await;
    let mut cells: Vec<i64> = result
        .rows
        .iter()
        .map(|row| match row.as_slice() {
            [Value::Integer(n)] => *n,
            other => panic!("{query}: {other:?}"),
        })
        .collect();
    cells.sort();
    cells
}

#[tokio::test]
async fn an_alias_under_offset_shows_its_own_value() {
    let db = open().await;
    for t in TABLES {
        // Without ORDER BY the OFFSET keeps any two rows. Each holds a sum.
        let offset = format!("SELECT qty + 1 AS k FROM {t} OFFSET 1");
        let kept = sorted_cells(&db, &offset).await;
        assert_eq!(kept.len(), 2, "{offset}: {kept:?}");
        assert!(
            kept.iter().all(|cell| [11, 21, 31].contains(cell)),
            "{offset}: {kept:?}"
        );

        let ordered = format!("SELECT qty + 1 AS k FROM {t} ORDER BY k OFFSET 1");
        let result = sql(&db, &ordered).await;
        assert_eq!(result.columns, ["k"], "{ordered}");
        assert_eq!(result.rows, [vec![int(21)], vec![int(31)]], "{ordered}");

        let filtered = format!("SELECT qty + 1 AS k FROM {t} WHERE qty > 15 ORDER BY k OFFSET 1");
        assert_eq!(
            sql(&db, &filtered).await.rows,
            [vec![int(31)]],
            "{filtered}"
        );

        let cte = format!(
            "WITH c AS (SELECT qty + 1 AS k FROM {t} ORDER BY qty OFFSET 1) \
             SELECT k FROM c ORDER BY k"
        );
        assert_eq!(
            sql(&db, &cte).await.rows,
            [vec![int(21)], vec![int(31)]],
            "{cte}"
        );
    }
}

#[tokio::test]
async fn a_window_alias_shows_its_own_value() {
    let db = open().await;
    for t in TABLES {
        // The window orders by the stored `k` and writes under the alias.
        let window = format!("SELECT row_number() OVER (ORDER BY k) AS k FROM {t} OFFSET 0");
        assert_eq!(sorted_cells(&db, &window).await, [1, 2, 3], "{window}");

        let paired =
            format!("SELECT qty, row_number() OVER (ORDER BY k) AS k FROM {t} ORDER BY qty");
        let result = sql(&db, &paired).await;
        assert_eq!(result.columns, ["qty", "k"], "{paired}");
        assert_eq!(
            result.rows,
            [
                vec![int(10), int(2)],
                vec![int(20), int(1)],
                vec![int(30), int(3)]
            ],
            "{paired}"
        );
    }
}

#[tokio::test]
async fn a_distinct_on_alias_shows_its_own_value() {
    let db = open().await;
    for t in TABLES {
        let distinct =
            format!("SELECT DISTINCT ON (grp) grp, qty + 1 AS k FROM {t} ORDER BY grp, qty DESC");
        assert_eq!(
            sql(&db, &distinct).await.rows,
            [vec![text("a"), int(21)], vec![text("b"), int(31)]],
            "{distinct}"
        );
        // The window value reaches the kept row.
        let ranked = format!(
            "SELECT DISTINCT ON (grp) grp, row_number() OVER (ORDER BY qty) AS k FROM {t} \
             ORDER BY grp, qty DESC"
        );
        assert_eq!(
            sql(&db, &ranked).await.rows,
            [vec![text("a"), int(2)], vec![text("b"), int(3)]],
            "{ranked}"
        );
    }
}

/// `dos_orders (k, cust_id, status, amount)` and `dos_vip (id)`. The VIP
/// rows hold amounts 5, 12, 20 and 50. Every row adds 7, 9 and 30, so a
/// window over every stored row numbers them differently.
async fn open_orders() -> Db {
    let storage = PagedbStorageMem::open_in_memory().await.expect("storage");
    let db = NodeDbLite::open(storage).await.expect("open");
    for statement in [
        "CREATE COLLECTION dos_orders (k TEXT NOT NULL PRIMARY KEY, cust_id TEXT, \
         status TEXT, amount BIGINT) WITH storage = 'strict'",
        "INSERT INTO dos_orders (k, cust_id, status, amount) VALUES \
         ('o1', 'c1', 'open', 20), ('o2', 'c1', 'paid', 50), ('o3', 'c1', 'open', 5), \
         ('o4', 'c2', 'paid', 7), ('o5', 'c2', 'open', 30), ('o7', 'c2', 'open', 9), \
         ('o6', 'c3', 'open', 12)",
        "CREATE COLLECTION dos_vip (id TEXT NOT NULL PRIMARY KEY) WITH storage = 'strict'",
        "INSERT INTO dos_vip (id) VALUES ('c3'), ('c1')",
    ] {
        sql(&db, statement).await;
    }
    db
}

/// A window reads only the rows a WHERE subquery keeps, as in PostgreSQL.
#[tokio::test]
async fn a_window_reads_only_the_rows_a_where_subquery_keeps() {
    let db = open_orders().await;

    let distinct_on = "SELECT DISTINCT ON (cust_id) cust_id, amount, \
                       row_number() OVER (ORDER BY amount) AS rn FROM dos_orders \
                       WHERE cust_id IN (SELECT id FROM dos_vip) ORDER BY cust_id, amount DESC";
    let result = sql(&db, distinct_on).await;
    assert_eq!(result.columns, ["cust_id", "amount", "rn"], "{distinct_on}");
    assert_eq!(
        result.rows,
        [
            vec![text("c1"), int(50), int(4)],
            vec![text("c3"), int(12), int(2)]
        ],
        "{distinct_on}"
    );
    // The ranking reads the window's value.
    let by_window = "SELECT DISTINCT ON (cust_id) cust_id, \
                     row_number() OVER (ORDER BY amount DESC) AS rn FROM dos_orders \
                     WHERE cust_id IN (SELECT id FROM dos_vip) ORDER BY cust_id, rn";
    assert_eq!(
        sql(&db, by_window).await.rows,
        [vec![text("c1"), int(1)], vec![text("c3"), int(3)]],
        "{by_window}"
    );

    let plain = "SELECT amount, row_number() OVER (ORDER BY amount) AS rn FROM dos_orders \
                 WHERE cust_id IN (SELECT id FROM dos_vip) ORDER BY amount";
    let numbered = vec![
        vec![int(5), int(1)],
        vec![int(12), int(2)],
        vec![int(20), int(3)],
        vec![int(50), int(4)],
    ];
    let result = sql(&db, plain).await;
    assert_eq!(result.columns, ["amount", "rn"], "{plain}");
    assert_eq!(result.rows, numbered, "{plain}");
    let exists = "SELECT amount, row_number() OVER (ORDER BY amount) AS rn FROM dos_orders \
                  WHERE EXISTS (SELECT 1 FROM dos_vip v WHERE v.id = dos_orders.cust_id) \
                  ORDER BY rn DESC";
    let mut reversed = numbered.clone();
    reversed.reverse();
    assert_eq!(sql(&db, exists).await.rows, reversed, "{exists}");
    let anti = "SELECT k, row_number() OVER (PARTITION BY cust_id ORDER BY amount DESC) AS r \
                FROM dos_orders WHERE cust_id NOT IN (SELECT id FROM dos_vip) ORDER BY k";
    assert_eq!(
        sql(&db, anti).await.rows,
        [
            vec![text("o4"), int(3)],
            vec![text("o5"), int(1)],
            vec![text("o7"), int(2)]
        ],
        "{anti}"
    );
}
