// SPDX-License-Identifier: Apache-2.0
//! UPSERT conflict semantics across document and columnar storage.

use std::sync::Arc;

use nodedb_client::NodeDb;
use nodedb_lite::{NodeDbLite, PagedbStorageMem, StorageEngine};
use nodedb_types::{Value, error::ErrorCode, result::QueryResult};

async fn open() -> Arc<NodeDbLite<PagedbStorageMem>> {
    let storage = PagedbStorageMem::open_in_memory().await.expect("storage");
    NodeDbLite::open(storage).await.expect("open")
}

async fn sql<S: StorageEngine>(db: &NodeDbLite<S>, query: &str) -> QueryResult {
    db.execute_sql(query, &[])
        .await
        .unwrap_or_else(|error| panic!("{query}: {error}"))
}

fn text(value: &str) -> Value {
    Value::String(value.into())
}

#[tokio::test]
async fn plain_document_upsert_overlays_supplied_fields_and_null() {
    let db = open().await;
    sql(&db, "CREATE COLLECTION docs").await;
    let inserted = sql(
        &db,
        "UPSERT INTO docs (id, body, kept) VALUES ('a', 'alpha', 7)",
    )
    .await;
    assert_eq!(inserted.rows_affected, 1);
    let updated = sql(&db, "UPSERT INTO docs (id, body) VALUES ('a', NULL)").await;
    assert_eq!(updated.rows_affected, 1);
    assert_eq!(
        sql(&db, "SELECT body, kept FROM docs WHERE id = 'a'")
            .await
            .rows,
        vec![vec![Value::Null, Value::Integer(7)]]
    );
}

#[tokio::test]
async fn conflict_assignments_read_stored_pre_image_and_excluded() {
    let db = open().await;
    sql(&db, "CREATE COLLECTION docs").await;
    sql(
        &db,
        "INSERT INTO docs (id, a, b, total, kept) VALUES ('a', 2, 5, 10, 'keep')",
    )
    .await;
    sql(&db, "INSERT INTO docs (id, a, b, total) VALUES ('a', 100, 200, 3) ON CONFLICT (id) DO UPDATE SET a = b, b = a, total = total + EXCLUDED.total").await;
    assert_eq!(
        sql(&db, "SELECT a, b, total, kept FROM docs WHERE id = 'a'")
            .await
            .rows,
        vec![vec![
            Value::Integer(5),
            Value::Integer(2),
            Value::Integer(13),
            text("keep")
        ]]
    );
    let before = sql(&db, "SELECT a, b, total, kept FROM docs WHERE id = 'a'").await;
    db.execute_sql("INSERT INTO docs (id, total) VALUES ('a', 0) ON CONFLICT (id) DO UPDATE SET a = 99, total = total / EXCLUDED.total", &[])
        .await.expect_err("division by zero");
    assert_eq!(
        sql(&db, "SELECT a, b, total, kept FROM docs WHERE id = 'a'")
            .await
            .rows,
        before.rows
    );
}

#[tokio::test]
async fn strict_upsert_uses_typed_keys_defaults_and_required_columns() {
    let db = open().await;
    sql(&db, "CREATE COLLECTION typed (key BIGINT NOT NULL PRIMARY KEY, body TEXT NOT NULL, n INT DEFAULT 9, kept TEXT) WITH storage = 'strict'").await;
    sql(
        &db,
        "UPSERT INTO typed (key, body, n, kept) VALUES (7, 'alpha', 2, 'keep')",
    )
    .await;
    sql(&db, "UPSERT INTO typed (key, body) VALUES (7, 'beta')").await;
    assert_eq!(
        sql(&db, "SELECT key, body, n, kept FROM typed WHERE key = 7")
            .await
            .rows,
        vec![vec![
            Value::Integer(7),
            text("beta"),
            Value::Integer(9),
            text("keep")
        ]]
    );
    sql(&db, "INSERT INTO typed (key, body, n) VALUES (7, 'ignored', 3) ON CONFLICT (key) DO UPDATE SET n = n + EXCLUDED.n").await;
    assert_eq!(
        sql(&db, "SELECT n, body FROM typed WHERE key = 7")
            .await
            .rows,
        vec![vec![Value::Integer(12), text("beta")]]
    );
    db.execute_sql("UPSERT INTO typed (key, body) VALUES (7, NULL)", &[])
        .await
        .expect_err("required body");
    db.execute_sql("UPSERT INTO typed (key) VALUES (8)", &[])
        .await
        .expect_err("missing required body");
    assert_eq!(
        sql(&db, "SELECT body FROM typed WHERE key = 7").await.rows,
        vec![vec![text("beta")]]
    );
    assert!(
        sql(&db, "SELECT key FROM typed WHERE key = 8")
            .await
            .rows
            .is_empty()
    );
    sql(
        &db,
        "CREATE COLLECTION uuids (key UUID NOT NULL PRIMARY KEY, n INT) WITH storage = 'strict'",
    )
    .await;
    for n in [1, 2] {
        sql(
            &db,
            &format!(
                "UPSERT INTO uuids (key, n) VALUES ('550e8400-e29b-41d4-a716-446655440000', {n})"
            ),
        )
        .await;
    }
    assert_eq!(
        sql(&db, "SELECT n FROM uuids").await.rows,
        vec![vec![Value::Integer(2)]]
    );
}

#[tokio::test]
async fn columnar_plain_upsert_replaces_and_assignments_patch() {
    let db = open().await;
    sql(
        &db,
        "CREATE COLLECTION cols (id TEXT PRIMARY KEY, n INT, kept TEXT) WITH (engine='columnar')",
    )
    .await;
    sql(
        &db,
        "UPSERT INTO cols (id, n, kept) VALUES ('a', 1, 'keep')",
    )
    .await;
    sql(&db, "UPSERT INTO cols (id, n) VALUES ('a', 2)").await;
    assert_eq!(
        sql(&db, "SELECT n, kept FROM cols WHERE id = 'a'")
            .await
            .rows,
        vec![vec![Value::Integer(2), Value::Null]]
    );
    sql(
        &db,
        "UPSERT INTO cols (id, n, kept) VALUES ('a', 5, 'retain')",
    )
    .await;
    sql(&db, "INSERT INTO cols (id, n) VALUES ('a', 3) ON CONFLICT (id) DO UPDATE SET n = n + EXCLUDED.n").await;
    assert_eq!(
        sql(&db, "SELECT n, kept FROM cols WHERE id = 'a'")
            .await
            .rows,
        vec![vec![Value::Integer(8), text("retain")]]
    );
    db.execute_sql("INSERT INTO cols (id, n) VALUES ('a', 0) ON CONFLICT (id) DO UPDATE SET n = n / EXCLUDED.n", &[]).await.expect_err("division by zero");
    assert_eq!(
        sql(&db, "SELECT n, kept FROM cols WHERE id = 'a'")
            .await
            .rows,
        vec![vec![Value::Integer(8), text("retain")]]
    );
}

#[tokio::test]
async fn primary_key_assignments_preserve_identity() {
    let db = open().await;
    for create in [
        "CREATE COLLECTION docs",
        "CREATE COLLECTION typed (id BIGINT NOT NULL PRIMARY KEY, n INT) WITH storage = 'strict'",
        "CREATE COLLECTION cols (id BIGINT PRIMARY KEY, n INT) WITH (engine='columnar')",
    ] {
        sql(&db, create).await;
    }
    for collection in ["docs", "typed", "cols"] {
        sql(
            &db,
            &format!("UPSERT INTO {collection} (id, n) VALUES (1, 2)"),
        )
        .await;
        for assignment in ["id", "EXCLUDED.id", "1"] {
            sql(&db, &format!("INSERT INTO {collection} (id, n) VALUES (1, 5) ON CONFLICT (id) DO UPDATE SET id = {assignment}, n = EXCLUDED.n")).await;
        }
        for assignment in ["2", "id + 0", "NULL"] {
            let error = db.execute_sql(&format!("INSERT INTO {collection} (id, n) VALUES (1, 9) ON CONFLICT (id) DO UPDATE SET id = {assignment}, n = EXCLUDED.n"), &[]).await.expect_err("identity change refused");
            assert_eq!(error.code(), ErrorCode::SQL_NOT_ENABLED, "{error}");
        }
        assert_eq!(
            sql(&db, &format!("SELECT n FROM {collection} WHERE id = 1"))
                .await
                .rows,
            vec![vec![Value::Integer(5)]]
        );
        assert!(
            sql(&db, &format!("SELECT n FROM {collection} WHERE id = 2"))
                .await
                .rows
                .is_empty()
        );
    }
}

#[tokio::test]
async fn multirow_upsert_commits_mixed_inserts_and_updates() {
    let db = open().await;
    for create in [
        "CREATE COLLECTION docs",
        "CREATE COLLECTION typed (id TEXT NOT NULL PRIMARY KEY, n INT) WITH storage = 'strict'",
        "CREATE COLLECTION cols (id TEXT PRIMARY KEY, n INT) WITH (engine='columnar')",
    ] {
        sql(&db, create).await;
    }
    for collection in ["docs", "typed", "cols"] {
        sql(
            &db,
            &format!("INSERT INTO {collection} (id, n) VALUES ('existing', 1)"),
        )
        .await;
        let result = sql(
            &db,
            &format!("UPSERT INTO {collection} (id, n) VALUES ('new', 2), ('existing', 3)"),
        )
        .await;
        assert_eq!(result.rows_affected, 2);
        let result = sql(&db, &format!("INSERT INTO {collection} (id, n) VALUES ('existing', 4), ('next', 5) ON CONFLICT (id) DO UPDATE SET n = n + EXCLUDED.n")).await;
        assert_eq!(result.rows_affected, 2);
        assert_eq!(
            sql(&db, &format!("SELECT id, n FROM {collection} ORDER BY id"))
                .await
                .rows,
            vec![
                vec![text("existing"), Value::Integer(7)],
                vec![text("new"), Value::Integer(2)],
                vec![text("next"), Value::Integer(5)]
            ]
        );
    }
}

#[tokio::test]
async fn declared_crdt_upsert_replaces_and_applies_conflict_assignments() {
    use nodedb_lite::WriteOp;
    use nodedb_types::Namespace;

    let db = open().await;
    db.create_collection("replicated", &[])
        .await
        .expect("create");
    let key = b"collection:replicated";
    let bytes = db
        .storage()
        .get(Namespace::Meta, key)
        .await
        .expect("read metadata")
        .expect("metadata");
    let mut meta: serde_json::Value = sonic_rs::from_slice(&bytes).expect("decode metadata");
    meta["crdt"] = serde_json::Value::Bool(true);
    db.storage()
        .batch_write(&[WriteOp::Put {
            ns: Namespace::Meta,
            key: key.to_vec(),
            value: sonic_rs::to_vec(&meta).expect("encode metadata"),
        }])
        .await
        .expect("declare CRDT");
    sql(
        &db,
        "UPSERT INTO replicated (id, n, kept) VALUES ('a', 1, 'removed')",
    )
    .await;
    sql(&db, "UPSERT INTO replicated (id, n) VALUES ('a', 2)").await;
    assert_eq!(
        sql(&db, "SELECT n, kept FROM replicated WHERE id = 'a'")
            .await
            .rows,
        vec![vec![Value::Integer(2), Value::Null]]
    );
    // Conflict assignments apply on a declared CRDT collection as on any
    // document collection: the stored row takes the assigned fields.
    let updated = sql(
        &db,
        "INSERT INTO replicated (id, n) VALUES ('a', 3) ON CONFLICT (id) DO UPDATE SET n = EXCLUDED.n + 10",
    )
    .await;
    assert_eq!(updated.rows_affected, 1);
    assert_eq!(
        sql(&db, "SELECT n, kept FROM replicated WHERE id = 'a'")
            .await
            .rows,
        vec![vec![Value::Integer(13), Value::Null]]
    );
}

#[tokio::test]
async fn unreadable_collection_metadata_refuses_upsert_before_mutation() {
    use nodedb_lite::WriteOp;
    use nodedb_types::Namespace;

    let db = open().await;
    db.create_collection("docs", &[]).await.expect("create");
    sql(&db, "INSERT INTO docs (id, n) VALUES ('a', 1)").await;
    let readable = db
        .storage()
        .get(Namespace::Meta, b"collection:docs")
        .await
        .expect("read metadata")
        .expect("metadata");
    db.storage()
        .batch_write(&[WriteOp::Put {
            ns: Namespace::Meta,
            key: b"collection:docs".to_vec(),
            value: b"unreadable metadata".to_vec(),
        }])
        .await
        .expect("write unreadable metadata");
    db.execute_sql("UPSERT INTO docs (id, n) VALUES ('a', 2)", &[])
        .await
        .expect_err("metadata decode error");
    // A read refuses unreadable metadata too, so the row is checked once the
    // metadata reads again.
    db.storage()
        .batch_write(&[WriteOp::Put {
            ns: Namespace::Meta,
            key: b"collection:docs".to_vec(),
            value: readable,
        }])
        .await
        .expect("restore metadata");
    assert_eq!(
        sql(&db, "SELECT n FROM docs WHERE id = 'a'").await.rows,
        vec![vec![Value::Integer(1)]]
    );
}

#[tokio::test]
async fn concurrent_strict_conflict_assignments_preserve_both_increments() {
    let db = open().await;
    sql(
        &db,
        "CREATE COLLECTION counts (id BIGINT NOT NULL PRIMARY KEY, n INT) WITH storage = 'strict'",
    )
    .await;
    sql(&db, "INSERT INTO counts (id, n) VALUES (1, 1)").await;
    let increment =
        "INSERT INTO counts (id, n) VALUES (1, 0) ON CONFLICT (id) DO UPDATE SET n = n + 1";
    let (first, second) = tokio::join!(
        db.execute_sql(increment, &[]),
        db.execute_sql(increment, &[])
    );
    first.expect("first increment");
    second.expect("second increment");
    assert_eq!(
        sql(&db, "SELECT n FROM counts WHERE id = 1").await.rows,
        vec![vec![Value::Integer(3)]]
    );
}
