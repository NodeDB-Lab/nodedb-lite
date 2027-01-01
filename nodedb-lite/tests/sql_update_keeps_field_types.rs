// SPDX-License-Identifier: Apache-2.0

//! An UPDATE keeps the type of every field it does not assign.
//!
//! A schemaless row holds an undeclared decimal `d` and an undeclared
//! timestamp `at`. An UPDATE of another field leaves both typed, in
//! autocommit and inside a transaction.
//!
//! Two checks tell a typed field from its text:
//! - `d = '1.5'` holds for the decimal `1.50`. Text `'1.50'` is not `'1.5'`.
//! - `at < '2020-03-05 11:00:00'` holds for the instant 10:30. Its ISO text
//!   `2020-03-05T10:30...` orders after the literal byte by byte.
//!
//! Run with:
//!   cargo nextest run -p nodedb-lite --test sql_update_keeps_field_types

use std::sync::Arc;

use nodedb_client::NodeDb;
use nodedb_lite::{NodeDbLite, PagedbStorageMem};
use nodedb_types::value::Value;

type Db = Arc<NodeDbLite<PagedbStorageMem>>;

async fn open() -> Db {
    let storage = PagedbStorageMem::open_in_memory().await.expect("storage");
    NodeDbLite::open(storage).await.expect("open")
}

/// Run `statements` in order on one session, so a `BEGIN` opens a block
/// the later statements run in.
async fn exec_all(db: &Db, statements: &[String]) {
    let mut session = db.session();
    for statement in statements {
        session
            .execute_sql(statement, &[])
            .await
            .unwrap_or_else(|e| panic!("{statement}: {e}"));
    }
}

/// A cell as PostgreSQL's text form. A decimal keeps its scale.
fn text(cell: &Value) -> String {
    match cell {
        Value::Null => String::new(),
        Value::Integer(n) => n.to_string(),
        Value::Decimal(d) => d.to_string(),
        Value::String(s) => s.clone(),
        other => format!("{other:?}"),
    }
}

/// The first cell of every row `query` returns.
async fn keys(db: &Db, query: &str) -> Vec<String> {
    db.execute_sql(query, &[])
        .await
        .unwrap_or_else(|e| panic!("{query}: {e}"))
        .rows
        .iter()
        .map(|row| row.first().map(text).unwrap_or_default())
        .collect()
}

/// Seed row `r1` into `collection`, run `update`, then check `d` and `at`
/// still compare and render typed. A staged write seeds the row inside a
/// transaction too.
async fn check_types_survive(db: &Db, collection: &str, update: &[String]) {
    let insert = format!(
        "INSERT INTO {collection} (id, n, d, at) \
         VALUES ('r1', 1, 1.50, TIMESTAMP '2020-03-05 10:30:00')"
    );
    let seed = if update.first().is_some_and(|sql| sql == "BEGIN") {
        vec!["BEGIN".to_string(), insert, "COMMIT".to_string()]
    } else {
        vec![insert]
    };
    exec_all(db, &seed).await;
    exec_all(db, update).await;
    let one = vec!["r1".to_string()];
    for predicate in [
        "d = 1.5",
        "d = 1.50",
        "at < '2020-03-05 11:00:00'",
        "at > TIMESTAMP '2020-03-05 10:00:00'",
        "n = 2",
    ] {
        let query = format!("SELECT id FROM {collection} WHERE {predicate}");
        assert_eq!(keys(db, &query).await, one, "{query}");
    }
    let query = format!("SELECT id FROM {collection} WHERE d = '1.5'");
    assert!(keys(db, &query).await.is_empty(), "{query}");
    let query = format!("SELECT d FROM {collection} WHERE id = 'r1'");
    assert_eq!(keys(db, &query).await, vec!["1.50".to_string()], "{query}");
}

fn bulk_update(collection: &str) -> Vec<String> {
    vec![format!("UPDATE {collection} SET n = 2 WHERE n = 1")]
}

fn staged_update(collection: &str) -> Vec<String> {
    vec![
        "BEGIN".to_string(),
        format!("UPDATE {collection} SET n = 2 WHERE n = 1"),
        "COMMIT".to_string(),
    ]
}

#[tokio::test]
async fn an_update_keeps_undeclared_fields_typed() {
    let db = open().await;
    for (collection, update) in [
        ("ukt_bulk", bulk_update("ukt_bulk")),
        ("ukt_staged", staged_update("ukt_staged")),
    ] {
        exec_all(
            &db,
            &[format!(
                "CREATE COLLECTION {collection} WITH (engine='document_schemaless')"
            )],
        )
        .await;
        check_types_survive(&db, collection, &update).await;
    }
}

/// An UPDATE that recomputes a generated column keeps the undeclared
/// fields typed, and stores the recomputed value.
#[tokio::test]
async fn a_generated_column_rewrite_keeps_undeclared_fields_typed() {
    let db = open().await;
    for (collection, update) in [
        ("ukt_gen_bulk", bulk_update("ukt_gen_bulk")),
        ("ukt_gen_staged", staged_update("ukt_gen_staged")),
    ] {
        exec_all(
            &db,
            &[format!(
                "CREATE COLLECTION {collection} (id TEXT PRIMARY KEY, n INT, \
                 twice INT GENERATED ALWAYS AS (n * 2)) WITH (engine='document_schemaless')"
            )],
        )
        .await;
        check_types_survive(&db, collection, &update).await;
        let sql = format!("SELECT twice FROM {collection} WHERE id = 'r1'");
        assert_eq!(keys(&db, &sql).await, vec!["4".to_string()], "{sql}");
    }
}

/// A point UPDATE by the document identity keeps the untouched fields typed
/// too.
#[tokio::test]
async fn a_point_update_keeps_undeclared_fields_typed() {
    let db = open().await;
    exec_all(
        &db,
        &["CREATE COLLECTION ukt_point WITH (engine='document_schemaless')".to_string()],
    )
    .await;
    check_types_survive(
        &db,
        "ukt_point",
        &["UPDATE ukt_point SET n = 2 WHERE id = 'r1'".to_string()],
    )
    .await;
}
