// SPDX-License-Identifier: Apache-2.0

//! The declared column list of a schemaless document collection.
//!
//! `CREATE COLLECTION` stores each declared column's raw type text, in
//! declaration order, and the list survives a reopen. The planner reads a
//! declared column's type, so a declared `INT` compared with text that spells
//! no integer fails at plan time. An undeclared field carries no plan-time
//! type and filters at run time. A bad `GENERATED` clause and a bad `DECIMAL`
//! typmod are refused at the `CREATE`.
//!
//! Run with:
//!   cargo nextest run -p nodedb-lite --test sql_schemaless_fields

use std::path::Path;
use std::sync::Arc;

use nodedb_client::NodeDb;
use nodedb_lite::{Encryption, NodeDbLite, PagedbStorageDefault};
use nodedb_types::error::{ErrorCode, NodeDbError};
use nodedb_types::value::Value;

type Db = Arc<NodeDbLite<PagedbStorageDefault>>;

const NAME: &str = "sf_declared";

/// The columns `NAME` declares, as `(name, raw type text)`.
fn declared_fields() -> Vec<(String, String)> {
    [
        ("id", "TEXT PRIMARY KEY"),
        ("n", "INT"),
        ("d", "DECIMAL(10,2)"),
        ("g", "INT GENERATED ALWAYS AS (n * 2)"),
        ("k", "INT DEFAULT 5"),
    ]
    .iter()
    .map(|(name, type_text)| (name.to_string(), type_text.to_string()))
    .collect()
}

async fn open(path: &Path) -> Db {
    let storage = PagedbStorageDefault::open(path, Encryption::Plaintext)
        .await
        .expect("open storage");
    NodeDbLite::open(storage).await.expect("open NodeDbLite")
}

async fn exec(db: &Db, statement: &str) {
    db.execute_sql(statement, &[])
        .await
        .unwrap_or_else(|e| panic!("{statement}: {e}"));
}

/// The error `statement` fails with.
async fn failure(db: &Db, statement: &str) -> NodeDbError {
    db.execute_sql(statement, &[])
        .await
        .err()
        .unwrap_or_else(|| panic!("{statement}: the statement must fail"))
}

/// The first cell of every row `query` returns, as text.
async fn keys(db: &Db, query: &str) -> Vec<String> {
    db.execute_sql(query, &[])
        .await
        .unwrap_or_else(|e| panic!("{query}: {e}"))
        .rows
        .iter()
        .map(|row| match row.first() {
            Some(Value::String(s)) => s.clone(),
            Some(other) => format!("{other:?}"),
            None => String::new(),
        })
        .collect()
}

/// The stored fields of collection `name`, `None` when it does not exist.
async fn stored_fields(db: &Db, name: &str) -> Option<Vec<(String, String)>> {
    db.list_collections()
        .await
        .expect("list_collections")
        .into_iter()
        .find(|meta| meta.name == name)
        .map(|meta| meta.fields)
}

/// A declared `INT` against text that spells no integer is `22P02`, and
/// against a boolean is `42883`. An undeclared field filters at run time.
async fn assert_declared_types_hold(db: &Db) {
    let error = failure(db, &format!("SELECT id FROM {NAME} WHERE n > 'abc'")).await;
    assert_eq!(
        error.code(),
        ErrorCode::INVALID_TEXT_REPRESENTATION,
        "{error}"
    );
    assert!(error.message().contains("\"abc\""), "{error}");
    let error = failure(db, &format!("SELECT id FROM {NAME} WHERE n = true")).await;
    assert_eq!(error.code(), ErrorCode::UNDEFINED_FUNCTION, "{error}");

    for (predicate, want) in [("extra > 'x'", &[][..]), ("extra = 7", &["r1"][..])] {
        let query = format!("SELECT id FROM {NAME} WHERE {predicate} ORDER BY id");
        assert_eq!(keys(db, &query).await, want, "{query}");
    }
    let query = format!("SELECT id FROM {NAME} WHERE n = 5 ORDER BY id");
    assert_eq!(keys(db, &query).await, ["r1"], "{query}");
}

/// The column list is stored verbatim and in order, and it survives a
/// reopen together with the plan-time types it declares.
#[tokio::test]
async fn declared_columns_persist_across_a_reopen() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("schemaless_fields.db");

    {
        let db = open(&path).await;
        exec(
            &db,
            &format!(
                "CREATE COLLECTION {NAME} (id TEXT PRIMARY KEY, n INT, d DECIMAL(10,2), \
                 g INT GENERATED ALWAYS AS (n * 2), k INT DEFAULT 5)"
            ),
        )
        .await;
        exec(
            &db,
            &format!("INSERT INTO {NAME} (id, n, extra) VALUES ('r1', 5, 7)"),
        )
        .await;
        assert_eq!(stored_fields(&db, NAME).await, Some(declared_fields()));
        assert_declared_types_hold(&db).await;
        db.flush().await.expect("flush");
        db.shutdown().await;
    }

    let db = open(&path).await;
    assert_eq!(stored_fields(&db, NAME).await, Some(declared_fields()));
    assert_declared_types_hold(&db).await;
    db.shutdown().await;
}

/// A bitemporal schemaless collection stores its column list too.
#[tokio::test]
async fn a_bitemporal_collection_stores_its_columns() {
    let dir = tempfile::tempdir().expect("tempdir");
    let db = open(&dir.path().join("bitemporal_fields.db")).await;
    exec(
        &db,
        "CREATE COLLECTION sf_history (id TEXT PRIMARY KEY, v any) WITH (bitemporal=true)",
    )
    .await;
    assert_eq!(
        stored_fields(&db, "sf_history").await,
        Some(vec![
            ("id".to_string(), "TEXT PRIMARY KEY".to_string()),
            ("v".to_string(), "any".to_string()),
        ])
    );
    db.shutdown().await;
}

/// A collection created with no column list stores no field.
#[tokio::test]
async fn an_undeclared_collection_stores_no_fields() {
    let dir = tempfile::tempdir().expect("tempdir");
    let db = open(&dir.path().join("undeclared_fields.db")).await;
    exec(&db, "CREATE COLLECTION sf_plain").await;
    assert_eq!(stored_fields(&db, "sf_plain").await, Some(Vec::new()));
    db.shutdown().await;
}

/// A bad `GENERATED` clause and a bad `DECIMAL` typmod are refused at the
/// `CREATE`, and no collection is created.
#[tokio::test]
async fn bad_declarations_are_refused_at_create() {
    let dir = tempfile::tempdir().expect("tempdir");
    let db = open(&dir.path().join("refused_fields.db")).await;
    for (name, statement, code) in [
        (
            "sf_bad_generated",
            "CREATE COLLECTION sf_bad_generated (id TEXT PRIMARY KEY, \
             g INT GENERATED ALWAYS AS (n +))",
            ErrorCode::BAD_REQUEST,
        ),
        (
            "sf_bad_typmod",
            "CREATE COLLECTION sf_bad_typmod (id TEXT PRIMARY KEY, d DECIMAL(1001,0))",
            ErrorCode::DATA_EXCEPTION,
        ),
        (
            "sf_bad_params",
            "CREATE COLLECTION sf_bad_params (id TEXT PRIMARY KEY, d DECIMAL(a,2)) \
             WITH (engine='document_schemaless')",
            ErrorCode::BAD_REQUEST,
        ),
        (
            "sf_bad_default",
            "CREATE COLLECTION sf_bad_default (id TEXT PRIMARY KEY, s SMALLINT DEFAULT 999999)",
            ErrorCode::OVERFLOW,
        ),
    ] {
        let error = failure(&db, statement).await;
        assert_eq!(error.code(), code, "{statement}: {error}");
        assert_eq!(stored_fields(&db, name).await, None, "{statement}");
    }
    db.shutdown().await;
}
