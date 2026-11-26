// SPDX-License-Identifier: Apache-2.0

//! The public API keeps the class of every typed error.
//!
//! A refusal reaches the caller under its own `ErrorCode`, never under
//! `STORAGE`.
//!
//! Run with:
//!   cargo nextest run -p nodedb-lite --test error_classes

pub mod common;

use std::collections::HashMap;

use nodedb_client::NodeDb;
use nodedb_lite::LiteError;
use nodedb_types::Value;
use nodedb_types::error::{ErrorCode, NodeDbError};

use crate::common::sql::open_lite;

async fn open_with_customers()
-> std::sync::Arc<nodedb_lite::NodeDbLite<nodedb_lite::PagedbStorageMem>> {
    let db = open_lite().await;
    db.execute_sql(
        "CREATE COLLECTION customers (id BIGINT NOT NULL PRIMARY KEY, name TEXT NOT NULL) \
         WITH storage = 'strict'",
        &[],
    )
    .await
    .expect("create strict");
    db
}

fn customer(id: i64, name: &str) -> [Value; 2] {
    [Value::Integer(id), Value::String(name.into())]
}

fn assert_class(error: &NodeDbError, expected: ErrorCode) {
    assert_eq!(error.code(), expected, "{error}");
    assert_ne!(error.code(), ErrorCode::STORAGE, "{error}");
}

#[tokio::test]
async fn a_missing_strict_collection_is_collection_not_found() {
    let db = open_lite().await;
    let insert = db
        .strict_insert("absent", &customer(1, "Alice"))
        .await
        .expect_err("insert into a missing collection");
    assert_class(&insert, ErrorCode::COLLECTION_NOT_FOUND);

    let delete = db
        .strict_delete("absent", &Value::Integer(1))
        .await
        .expect_err("delete from a missing collection");
    assert_class(&delete, ErrorCode::COLLECTION_NOT_FOUND);
}

#[tokio::test]
async fn a_duplicate_primary_key_is_a_bad_request() {
    let db = open_with_customers().await;
    db.strict_insert("customers", &customer(1, "Alice"))
        .await
        .expect("first insert");
    let duplicate = db
        .strict_insert("customers", &customer(1, "Again"))
        .await
        .expect_err("second insert with the same key");
    assert_class(&duplicate, ErrorCode::BAD_REQUEST);
}

#[tokio::test]
async fn a_patch_of_an_absent_row_is_an_undefined_object() {
    let db = open_with_customers().await;
    let updates = HashMap::from([("name".to_string(), Value::String("Bob".into()))]);
    let patch = db
        .strict_crdt_patch("customers", &Value::Integer(9), &updates)
        .await
        .expect_err("patch of a row that does not exist");
    assert_class(&patch, ErrorCode::UNDEFINED_OBJECT);
}

#[tokio::test]
async fn an_as_of_read_of_a_plain_collection_is_a_bad_request() {
    let db = open_lite().await;
    let read = db
        .document_get_as_of("plain", "a", None, None)
        .await
        .expect_err("as-of read of a collection without bitemporal history");
    assert_class(&read, ErrorCode::BAD_REQUEST);
}

#[test]
fn a_lite_error_keeps_its_class_through_the_public_conversion() {
    let mismatch = NodeDbError::from(LiteError::TypeMismatch {
        collection: "c".into(),
        detail: "a text value in an integer column".into(),
    });
    assert_class(&mismatch, ErrorCode::TYPE_MISMATCH);

    let read_only = NodeDbError::from(LiteError::ReadOnly {
        operation: "write".into(),
    });
    assert_class(&read_only, ErrorCode::MIRROR_READ_ONLY);

    let undefined = NodeDbError::from(LiteError::UndefinedObject {
        object: "document".into(),
    });
    assert_class(&undefined, ErrorCode::UNDEFINED_OBJECT);
}
