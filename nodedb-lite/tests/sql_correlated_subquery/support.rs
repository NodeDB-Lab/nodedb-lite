// SPDX-License-Identifier: Apache-2.0
//! The seeded collections and the row readers every case uses.

use std::sync::Arc;

use nodedb_client::NodeDb;
use nodedb_lite::{NodeDbLite, PagedbStorageMem};
use nodedb_types::error::{ErrorCode, NodeDbError};
use nodedb_types::result::QueryResult;
use nodedb_types::value::Value;

/// `users (id, name)`, `orders (k, cust_id, amount)` and
/// `tags (t, user_id, tag)` as strict collections.
pub async fn open() -> Arc<NodeDbLite<PagedbStorageMem>> {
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

pub async fn exec_all(db: &NodeDbLite<PagedbStorageMem>, statements: &[&str]) {
    for statement in statements {
        sql(db, statement).await;
    }
}

pub async fn sql(db: &NodeDbLite<PagedbStorageMem>, query: &str) -> QueryResult {
    db.execute_sql(query, &[])
        .await
        .unwrap_or_else(|e| panic!("{query}: {e}"))
}

/// The error `query` fails with.
pub async fn refusal(db: &NodeDbLite<PagedbStorageMem>, query: &str) -> NodeDbError {
    match db.execute_sql(query, &[]).await {
        Ok(result) => panic!("{query}: expected an error, got {:?}", result.rows),
        Err(error) => error,
    }
}

/// The error class `query` fails with.
pub async fn refusal_code(db: &NodeDbLite<PagedbStorageMem>, query: &str) -> ErrorCode {
    refusal(db, query).await.code()
}

/// One cell as text. A whole float or decimal renders as an integer, so a
/// sum reads the same whatever numeric type it carries.
pub fn text(value: &Value) -> String {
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
pub async fn rows(db: &NodeDbLite<PagedbStorageMem>, query: &str) -> Vec<Vec<String>> {
    sql(db, query)
        .await
        .rows
        .iter()
        .map(|row| row.iter().map(text).collect())
        .collect()
}

/// The first column of every row of `query`.
pub async fn keys(db: &NodeDbLite<PagedbStorageMem>, query: &str) -> Vec<String> {
    rows(db, query)
        .await
        .into_iter()
        .map(|row| row.into_iter().next().unwrap_or_default())
        .collect()
}

pub fn list(cells: &[&str]) -> Vec<String> {
    cells.iter().map(|c| c.to_string()).collect()
}

pub fn table(rows: &[&[&str]]) -> Vec<Vec<String>> {
    rows.iter().map(|row| list(row)).collect()
}
