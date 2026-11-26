// SPDX-License-Identifier: Apache-2.0
//! Shared setup and assertions for the transaction-block tests.

use std::path::Path;
use std::sync::Arc;

use nodedb_client::NodeDb;
use nodedb_lite::{
    Encryption, LiteSession, NodeDbLite, PagedbStorageDefault, PagedbStorageMem, StorageEngine,
};
use nodedb_types::error::{ErrorCode, NodeDbError};
use nodedb_types::result::QueryResult;
use nodedb_types::value::Value;

/// A fresh in-memory database.
pub async fn open_mem() -> Arc<NodeDbLite<PagedbStorageMem>> {
    let storage = PagedbStorageMem::open_in_memory()
        .await
        .expect("in-memory storage");
    NodeDbLite::open(storage).await.expect("open database")
}

/// The on-disk database at `path`, created on first open.
pub async fn open_disk(path: &Path) -> Arc<NodeDbLite<PagedbStorageDefault>> {
    let storage = PagedbStorageDefault::open(path, Encryption::Plaintext)
        .await
        .expect("on-disk storage");
    NodeDbLite::open(storage).await.expect("open database")
}

/// Run `query` outside any block through the plain SQL entry point.
pub async fn sql<S: StorageEngine>(db: &NodeDbLite<S>, query: &str) -> QueryResult {
    db.execute_sql(query, &[])
        .await
        .unwrap_or_else(|error| panic!("{query}: {error}"))
}

/// Run `query` in `session` and require success.
pub async fn run<S: StorageEngine>(session: &mut LiteSession<'_, S>, query: &str) -> QueryResult {
    session
        .execute_sql(query, &[])
        .await
        .unwrap_or_else(|error| panic!("{query}: {error}"))
}

/// Run `query` in `session` and require a transaction error. Returns its SQLSTATE.
pub async fn refused<S: StorageEngine>(
    session: &mut LiteSession<'_, S>,
    query: &str,
) -> &'static str {
    let error = session
        .execute_sql(query, &[])
        .await
        .expect_err(&format!("{query} must fail"));
    sqlstate(&error)
}

/// The SQLSTATE of a transaction-block error, from its error code.
pub fn sqlstate(error: &NodeDbError) -> &'static str {
    let code = error.code();
    [
        (ErrorCode::IN_FAILED_SQL_TRANSACTION, "25P02"),
        (ErrorCode::NO_ACTIVE_SQL_TRANSACTION, "25P01"),
        (ErrorCode::INVALID_SAVEPOINT_SPECIFICATION, "3B001"),
        (ErrorCode::ACTIVE_SQL_TRANSACTION, "25001"),
        (ErrorCode::INVALID_TRANSACTION_STATE, "25000"),
        (ErrorCode::SQL_NOT_ENABLED, "0A000"),
    ]
    .into_iter()
    .find(|(known, _)| *known == code)
    .map(|(_, state)| state)
    .unwrap_or_else(|| panic!("expected a transaction-block error, got {error:?}"))
}

/// Create collection `docs` with rows `a` (n = 1) and `b` (n = 2).
pub async fn seed<S: StorageEngine>(db: &NodeDbLite<S>) {
    sql(db, "CREATE COLLECTION docs").await;
    sql(db, "INSERT INTO docs (id, n) VALUES ('a', 1), ('b', 2)").await;
}

/// The `id` column of `result`, in row order.
pub fn ids(result: &QueryResult) -> Vec<String> {
    let column = result
        .columns
        .iter()
        .position(|column| column == "id")
        .expect("result has an id column");
    result
        .rows
        .iter()
        .map(|row| match &row[column] {
            Value::String(id) => id.clone(),
            other => panic!("id is {other:?}"),
        })
        .collect()
}

/// The ids `docs` holds in published state.
pub async fn published_ids<S: StorageEngine>(db: &NodeDbLite<S>) -> Vec<String> {
    ids(&sql(db, "SELECT id FROM docs ORDER BY id").await)
}

/// The `n` of row `id` of `docs`, read in `session`. `None` when absent.
pub async fn n_in<S: StorageEngine>(session: &mut LiteSession<'_, S>, id: &str) -> Option<Value> {
    let result = run(session, &format!("SELECT n FROM docs WHERE id = '{id}'")).await;
    result.rows.into_iter().next().map(|mut row| row.remove(0))
}
