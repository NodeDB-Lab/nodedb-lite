// SPDX-License-Identifier: Apache-2.0

//! End-to-end runtime and DDL tests for `TYPEGUARD` defaults, values, checks,
//! validation, dot-paths, transactions, CRDT merges, and `CONVERT TO document_strict`.

use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;

use nodedb_client::NodeDb;
use nodedb_lite::{Encryption, NodeDbLite, PagedbStorageDefault, PagedbStorageMem};
use nodedb_types::document::Document;
use nodedb_types::error::{ErrorCode, ErrorDetails, NodeDbError};
use nodedb_types::value::Value;

type MemDb = Arc<NodeDbLite<PagedbStorageMem>>;
type FileDb = Arc<NodeDbLite<PagedbStorageDefault>>;

async fn open_mem() -> MemDb {
    let storage = PagedbStorageMem::open_in_memory()
        .await
        .expect("open in-memory storage");
    NodeDbLite::open(storage).await.expect("open NodeDbLite")
}

async fn open_file(path: &Path) -> FileDb {
    let storage = PagedbStorageDefault::open(path, Encryption::Plaintext)
        .await
        .expect("open storage");
    NodeDbLite::open(storage).await.expect("open NodeDbLite")
}

async fn exec<S: nodedb_lite::StorageEngine>(
    db: &NodeDbLite<S>,
    sql: &str,
) -> nodedb_types::result::QueryResult {
    db.execute_sql(sql, &[])
        .await
        .unwrap_or_else(|error| panic!("{sql}: {error}"))
}

async fn failure<S: nodedb_lite::StorageEngine>(db: &NodeDbLite<S>, sql: &str) -> NodeDbError {
    db.execute_sql(sql, &[])
        .await
        .err()
        .unwrap_or_else(|| panic!("{sql}: expected failure"))
}

fn s(v: &str) -> Value {
    Value::String(v.into())
}

fn assert_guard_violation(err: &NodeDbError, expected_coll: &str) {
    assert_eq!(err.code(), ErrorCode::TYPE_GUARD_VIOLATION, "{err}");
    assert!(err.is_type_guard_violation(), "{err:?}");
    assert!(
        matches!(
            err.details(),
            ErrorDetails::TypeGuardViolation { collection } if collection == expected_coll
        ),
        "{err:?}"
    );
}

#[tokio::test]
async fn default_and_value_injection_across_sql_write_paths() {
    let db = open_mem().await;
    exec(&db, "CREATE COLLECTION articles").await;
    exec(
        &db,
        "CREATE TYPEGUARD ON articles (
            title STRING REQUIRED,
            status STRING REQUIRED DEFAULT 'draft' CHECK (status IN ('draft', 'published')),
            slug STRING VALUE LOWER(REPLACE(title, ' ', '-'))
        )",
    )
    .await;

    let ret = exec(
        &db,
        "INSERT INTO articles (id, title) VALUES ('a1', 'Hello World') RETURNING id, status, slug",
    )
    .await;
    assert_eq!(ret.columns, ["id", "status", "slug"]);
    assert_eq!(ret.rows, vec![vec![s("a1"), s("draft"), s("hello-world")]]);

    exec(
        &db,
        "INSERT INTO articles (id, title, status, slug) VALUES ('a2', 'Custom Post', 'published', 'user-slug')",
    )
    .await;
    exec(
        &db,
        "INSERT INTO articles (id, title, status) VALUES ('a3', 'Null Status', NULL)",
    )
    .await;

    let check_rows = exec(&db, "SELECT id, status, slug FROM articles ORDER BY id").await;
    assert_eq!(
        check_rows.rows,
        vec![
            vec![s("a1"), s("draft"), s("hello-world")],
            vec![s("a2"), s("published"), s("custom-post")],
            vec![s("a3"), s("draft"), s("null-status")],
        ]
    );

    exec(&db, "CREATE COLLECTION staging").await;
    exec(
        &db,
        "INSERT INTO staging (id, title) VALUES ('a4', 'From Select')",
    )
    .await;
    exec(
        &db,
        "INSERT INTO articles (id, title) SELECT id, title FROM staging",
    )
    .await;
    assert_eq!(
        exec(&db, "SELECT status, slug FROM articles WHERE id = 'a4'")
            .await
            .rows,
        vec![vec![s("draft"), s("from-select")]]
    );

    exec(
        &db,
        "UPDATE articles SET title = 'Updated Title', slug = 'bad-override' WHERE id = 'a1'",
    )
    .await;
    assert_eq!(
        exec(&db, "SELECT status, slug FROM articles WHERE id = 'a1'")
            .await
            .rows,
        vec![vec![s("draft"), s("updated-title")]]
    );

    exec(
        &db,
        "UPSERT INTO articles (id, title) VALUES ('a2', 'Upsert Merge')",
    )
    .await;
    assert_eq!(
        exec(&db, "SELECT status, slug FROM articles WHERE id = 'a2'")
            .await
            .rows,
        vec![vec![s("published"), s("upsert-merge")]]
    );

    exec(
        &db,
        "INSERT INTO articles (id, title, status) VALUES ('a3', 'Conflict Title', 'published') \
         ON CONFLICT (id) DO UPDATE SET title = EXCLUDED.title, status = EXCLUDED.status",
    )
    .await;
    assert_eq!(
        exec(&db, "SELECT status, slug FROM articles WHERE id = 'a3'")
            .await
            .rows,
        vec![vec![s("published"), s("conflict-title")]]
    );

    let bad_insert = failure(
        &db,
        "INSERT INTO articles (id, title, status) VALUES ('bad', 'Bad', 'archived')",
    )
    .await;
    assert_guard_violation(&bad_insert, "articles");

    let mut session = db.session();
    session.execute_sql("BEGIN", &[]).await.expect("BEGIN");
    session
        .execute_sql(
            "INSERT INTO articles (id, title) VALUES ('tx1', 'Tx Item')",
            &[],
        )
        .await
        .expect("tx insert");
    session
        .execute_sql("SAVEPOINT before_bad", &[])
        .await
        .expect("SAVEPOINT");
    let bad_tx = session
        .execute_sql(
            "INSERT INTO articles (id, title, status) VALUES ('tx2', 'Tx Bad', 'archived')",
            &[],
        )
        .await
        .expect_err("expected tx guard violation");
    assert_guard_violation(&bad_tx, "articles");
    session
        .execute_sql("ROLLBACK TO SAVEPOINT before_bad", &[])
        .await
        .expect("ROLLBACK TO SAVEPOINT");
    session.execute_sql("COMMIT", &[]).await.expect("COMMIT");
    assert_eq!(
        exec(&db, "SELECT slug FROM articles WHERE id = 'tx1'")
            .await
            .rows,
        vec![vec![s("tx-item")]]
    );
}

#[tokio::test]
async fn validate_typeguard_and_legacy_partial_update() {
    let db = open_mem().await;
    exec(&db, "CREATE COLLECTION items").await;
    exec(&db, "INSERT INTO items (id, extra) VALUES ('leg1', 10)").await;
    exec(
        &db,
        "INSERT INTO items (id, name, price) VALUES ('leg2', 'ok', -5)",
    )
    .await;
    exec(
        &db,
        "INSERT INTO items (id, name, price) VALUES ('ok1', 'valid', 12)",
    )
    .await;

    exec(
        &db,
        "CREATE TYPEGUARD ON items (
            name STRING REQUIRED,
            price INT CHECK (price > 0),
            status STRING DEFAULT 'active'
        )",
    )
    .await;

    let val = exec(&db, "VALIDATE TYPEGUARD ON items").await;
    assert_eq!(val.columns, ["document_id", "field", "violation"]);
    assert_eq!(val.rows.len(), 2, "{:?}", val.rows);
    assert_eq!(val.rows[0][0], Value::String("leg1".into()));
    assert_eq!(val.rows[0][1], Value::String("name".into()));
    assert_eq!(val.rows[1][0], Value::String("leg2".into()));
    assert_eq!(val.rows[1][1], Value::String("price".into()));

    exec(&db, "UPDATE items SET extra = 20 WHERE id = 'leg1'").await;
    let leg1 = db
        .document_get("items", "leg1")
        .await
        .expect("get leg1")
        .expect("leg1 exists");
    assert_eq!(leg1.fields.get("extra"), Some(&Value::Integer(20)));
    assert_eq!(
        leg1.fields.get("status"),
        Some(&Value::String("active".into()))
    );

    exec(&db, "UPDATE items SET name = 'fixed' WHERE id = 'leg1'").await;
    exec(&db, "UPDATE items SET price = 5 WHERE id = 'leg2'").await;
    let clean = exec(&db, "VALIDATE TYPEGUARD ON items").await;
    assert!(clean.rows.is_empty(), "{:?}", clean.rows);
}

#[tokio::test]
async fn crdt_merged_row_update_refusal() {
    let db = open_mem().await;
    exec(&db, "CREATE COLLECTION crdt_orders WITH (crdt=true)").await;
    exec(
        &db,
        "CREATE TYPEGUARD ON crdt_orders (
            qty INT REQUIRED CHECK (qty + bonus <= 20),
            bonus INT REQUIRED CHECK (bonus >= 0)
        )",
    )
    .await;
    exec(
        &db,
        "INSERT INTO crdt_orders (id, qty, bonus) VALUES ('o1', 10, 5)",
    )
    .await;

    let err = failure(&db, "UPDATE crdt_orders SET bonus = 15 WHERE id = 'o1'").await;
    assert_guard_violation(&err, "crdt_orders");

    assert_eq!(
        exec(&db, "SELECT bonus FROM crdt_orders WHERE id = 'o1'")
            .await
            .rows,
        vec![vec![Value::Integer(5)]]
    );
}

#[tokio::test]
async fn ddl_lifecycle_show_and_reopen_persistence() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("tg_persist.db");

    {
        let db = open_file(&path).await;
        exec(&db, "CREATE COLLECTION docs").await;
        exec(&db, "CREATE COLLECTION other_docs").await;
        exec(
            &db,
            "CREATE TYPEGUARD ON docs (title STRING REQUIRED, count INT CHECK (count >= 0))",
        )
        .await;
        exec(&db, "CREATE TYPEGUARD ON other_docs (code STRING REQUIRED)").await;

        let show_one = exec(&db, "SHOW TYPEGUARD ON docs").await;
        assert_eq!(show_one.columns, ["field", "type", "required", "check"]);
        assert_eq!(
            show_one.rows,
            vec![
                vec![s("title"), s("STRING"), Value::Bool(true), Value::Null],
                vec![s("count"), s("INT"), Value::Bool(false), s("count >= 0")],
            ]
        );

        let show_all = exec(&db, "SHOW TYPEGUARDS").await;
        assert_eq!(show_all.columns, ["collection", "fields"]);
        assert_eq!(
            show_all.rows,
            vec![
                vec![s("docs"), s("title, count")],
                vec![s("other_docs"), s("code")],
            ]
        );

        exec(
            &db,
            "ALTER TYPEGUARD ON docs ADD tag STRING DEFAULT 'general'",
        )
        .await;
        exec(&db, "ALTER TYPEGUARD ON docs DROP count").await;
        exec(&db, "DROP TYPEGUARD ON other_docs").await;
        exec(&db, "DROP TYPEGUARD IF EXISTS ON other_docs").await;
        exec(
            &db,
            "CREATE OR REPLACE TYPEGUARD ON docs (title STRING REQUIRED, level INT DEFAULT 1)",
        )
        .await;
        db.flush().await.expect("flush");
        db.shutdown().await;
    }

    let db = open_file(&path).await;
    let show = exec(&db, "SHOW TYPEGUARD ON docs").await;
    assert_eq!(show.rows.len(), 2);
    exec(
        &db,
        "INSERT INTO docs (id, title) VALUES ('d1', 'After Reopen')",
    )
    .await;
    assert_eq!(
        exec(&db, "SELECT level FROM docs WHERE id = 'd1'")
            .await
            .rows,
        vec![vec![Value::Integer(1)]]
    );
    let err = failure(&db, "INSERT INTO docs (id) VALUES ('d2')").await;
    assert_guard_violation(&err, "docs");
    db.shutdown().await;
}

#[tokio::test]
async fn dot_path_nested_fields_and_convert_to_document_strict() {
    let db = open_mem().await;
    exec(&db, "CREATE COLLECTION events").await;
    exec(
        &db,
        "CREATE TYPEGUARD ON events (
            metadata.source STRING REQUIRED CHECK (metadata.source IN ('web', 'api')) DEFAULT 'web',
            metadata.tag STRING DEFAULT 'v1'
        )",
    )
    .await;

    let mut d1 = Document::new("e1");
    d1.set(
        "metadata",
        Value::Object(HashMap::from([
            ("source".into(), Value::String("api".into())),
            ("author".into(), Value::String("alice".into())),
        ])),
    );
    db.document_put("events", d1)
        .await
        .expect("put valid nested");

    exec(&db, "INSERT INTO events (id, note) VALUES ('e2', 'auto')").await;
    let e2 = db
        .document_get("events", "e2")
        .await
        .expect("get e2")
        .expect("e2 exists");
    let Some(Value::Object(meta2)) = e2.fields.get("metadata") else {
        panic!("expected nested metadata object, got {:?}", e2.fields);
    };
    assert_eq!(meta2.get("source"), Some(&Value::String("web".into())));
    assert_eq!(meta2.get("tag"), Some(&Value::String("v1".into())));

    exec(
        &db,
        "UPDATE events SET note = 'keep-siblings' WHERE id = 'e1'",
    )
    .await;
    let e1 = db
        .document_get("events", "e1")
        .await
        .expect("get e1")
        .expect("e1 exists");
    let Some(Value::Object(meta1)) = e1.fields.get("metadata") else {
        panic!("expected nested metadata object");
    };
    assert_eq!(meta1.get("author"), Some(&Value::String("alice".into())));
    assert_eq!(meta1.get("source"), Some(&Value::String("api".into())));
    assert_eq!(meta1.get("tag"), Some(&Value::String("v1".into())));

    let mut bad = Document::new("bad");
    bad.set(
        "metadata",
        Value::Object(HashMap::from([(
            "source".into(),
            Value::String("cli".into()),
        )])),
    );
    let err = db
        .document_put("events", bad)
        .await
        .expect_err("invalid nested check");
    assert!(err.is_type_guard_violation(), "{err}");

    exec(&db, "CREATE COLLECTION blog").await;
    exec(
        &db,
        "CREATE TYPEGUARD ON blog (
            title STRING REQUIRED,
            status STRING DEFAULT 'draft',
            slug STRING VALUE LOWER(REPLACE(title, ' ', '-'))
        )",
    )
    .await;
    exec(
        &db,
        "INSERT INTO blog (id, title) VALUES ('b1', 'First Post')",
    )
    .await;

    exec(&db, "CONVERT blog TO document_strict").await;
    let strict_schema = db
        .strict_engine()
        .schema("blog")
        .expect("strict schema after CONVERT");
    let status_col = strict_schema
        .columns
        .iter()
        .find(|c| c.name == "status")
        .expect("status col");
    let slug_col = strict_schema
        .columns
        .iter()
        .find(|c| c.name == "slug")
        .expect("slug col");
    assert!(status_col.generated_expr.is_some());
    assert!(slug_col.generated_expr.is_some());

    exec(
        &db,
        "INSERT INTO blog (id, title) VALUES ('b2', 'Second Post')",
    )
    .await;
    assert_eq!(
        exec(&db, "SELECT id, title, status, slug FROM blog ORDER BY id")
            .await
            .rows,
        vec![
            vec![s("b1"), s("First Post"), s("draft"), s("first-post")],
            vec![s("b2"), s("Second Post"), s("draft"), s("second-post")],
        ]
    );
}
