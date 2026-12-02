// SPDX-License-Identifier: Apache-2.0

//! Declaration-time gates for `TYPEGUARD` `DEFAULT`, `VALUE`, syntax, and CRDT rules.

use std::sync::Arc;

use nodedb_client::NodeDb;
use nodedb_lite::{NodeDbLite, PagedbStorageMem};
use nodedb_types::error::{ErrorCode, NodeDbError};

type Db = Arc<NodeDbLite<PagedbStorageMem>>;

async fn open() -> Db {
    let storage = PagedbStorageMem::open_in_memory()
        .await
        .expect("open in-memory storage");
    NodeDbLite::open(storage).await.expect("open NodeDbLite")
}

async fn exec(db: &Db, sql: &str) {
    db.execute_sql(sql, &[])
        .await
        .unwrap_or_else(|error| panic!("{sql}: {error}"));
}

async fn failure(db: &Db, sql: &str) -> NodeDbError {
    db.execute_sql(sql, &[])
        .await
        .err()
        .unwrap_or_else(|| panic!("{sql}: expected error"))
}

async fn stored_guard_count(db: &Db, name: &str) -> usize {
    db.list_collections()
        .await
        .expect("list_collections")
        .into_iter()
        .find(|m| m.name == name)
        .map_or(0, |m| m.type_guards.len())
}

#[tokio::test]
async fn unknown_function_in_default_or_value_fails_with_undefined_function() {
    let db = open().await;
    exec(&db, "CREATE COLLECTION docs").await;

    for stmt in [
        "CREATE TYPEGUARD ON docs (tag STRING DEFAULT nonexistent_fn('x'))",
        "CREATE TYPEGUARD ON docs (tag STRING VALUE bogus_transform(title))",
        "CREATE TYPEGUARD ON docs (tag STRING DEFAULT LOWER(unknown_inner(title)))",
    ] {
        let err = failure(&db, stmt).await;
        assert_eq!(err.code(), ErrorCode::UNDEFINED_FUNCTION, "{stmt}: {err}");
        assert_eq!(stored_guard_count(&db, "docs").await, 0, "{stmt}");
    }

    exec(&db, "CREATE TYPEGUARD ON docs (title STRING REQUIRED)").await;
    for stmt in [
        "ALTER TYPEGUARD ON docs ADD tag STRING DEFAULT missing_fn('y')",
        "ALTER TYPEGUARD ON docs ADD slug STRING VALUE missing_slug(title)",
    ] {
        let err = failure(&db, stmt).await;
        assert_eq!(err.code(), ErrorCode::UNDEFINED_FUNCTION, "{stmt}: {err}");
    }
    assert_eq!(stored_guard_count(&db, "docs").await, 1);
}

#[tokio::test]
async fn volatile_and_generator_default_or_value_are_refused_and_not_persisted() {
    let db = open().await;
    exec(&db, "CREATE COLLECTION docs").await;

    for expr in [
        "now()",
        "uuid_v7()",
        "UUID_V7",
        "ulid",
        "current_timestamp",
        "nextval('doc_seq')",
    ] {
        for clause in ["DEFAULT", "VALUE"] {
            let stmt = format!("CREATE TYPEGUARD ON docs (gen_col STRING {clause} {expr})");
            let err = failure(&db, &stmt).await;
            assert_eq!(err.code(), ErrorCode::BAD_REQUEST, "{stmt}: {err}");
            assert_eq!(stored_guard_count(&db, "docs").await, 0, "{stmt}");
        }
    }

    let show_all = db
        .execute_sql("SHOW TYPEGUARDS", &[])
        .await
        .expect("SHOW TYPEGUARDS");
    assert!(show_all.rows.is_empty(), "{:?}", show_all.rows);
}

#[tokio::test]
async fn unparseable_expressions_bad_syntax_and_mutually_exclusive_clauses_fail() {
    let db = open().await;
    exec(&db, "CREATE COLLECTION docs").await;

    for stmt in [
        "CREATE TYPEGUARD ON docs ()",
        "CREATE TYPEGUARD ON docs",
        "CREATE TYPEGUARD ON docs (bad NOT_A_TYPE)",
        "CREATE TYPEGUARD ON docs (age INT CHECK (age >= ))",
        "CREATE TYPEGUARD ON docs (age INT CHECK ())",
        "CREATE TYPEGUARD ON docs (status STRING DEFAULT 'a' VALUE 'b')",
        "CREATE TYPEGUARD ON docs (x INT DEFAULT 1 +)",
        "CREATE TYPEGUARD ON docs (x INT VALUE CAST(1 AS INT))",
        "CREATE TYPEGUARD ON docs (x INT DEFAULT setval('seq', 1))",
        "CREATE TYPEGUARD ON docs (a INT, a STRING)",
    ] {
        let err = failure(&db, stmt).await;
        assert_eq!(err.code(), ErrorCode::BAD_REQUEST, "{stmt}: {err}");
        assert_eq!(stored_guard_count(&db, "docs").await, 0, "{stmt}");
    }
}

#[tokio::test]
async fn missing_non_schemaless_duplicate_and_missing_target_errors() {
    let db = open().await;

    for stmt in [
        "CREATE TYPEGUARD ON absent (a STRING)",
        "ALTER TYPEGUARD ON absent ADD a STRING",
        "ALTER TYPEGUARD ON absent DROP a",
        "DROP TYPEGUARD ON absent",
        "SHOW TYPEGUARD ON absent",
        "VALIDATE TYPEGUARD ON absent",
    ] {
        let err = failure(&db, stmt).await;
        assert_eq!(err.code(), ErrorCode::COLLECTION_NOT_FOUND, "{stmt}: {err}");
    }

    exec(&db, "DROP TYPEGUARD IF EXISTS ON absent").await;

    exec(
        &db,
        "CREATE COLLECTION strict_tbl (id BIGINT PRIMARY KEY, name TEXT) WITH (engine='strict')",
    )
    .await;
    exec(
        &db,
        "CREATE COLLECTION col_tbl (id BIGINT PRIMARY KEY, name TEXT) WITH (engine='columnar')",
    )
    .await;
    exec(
        &db,
        "CREATE COLLECTION kv_tbl (k TEXT PRIMARY KEY, v TEXT) WITH (engine='kv')",
    )
    .await;

    for coll in ["strict_tbl", "col_tbl", "kv_tbl"] {
        let err = failure(&db, &format!("CREATE TYPEGUARD ON {coll} (a STRING)")).await;
        assert_eq!(err.code(), ErrorCode::SQL_NOT_ENABLED, "{coll}: {err}");
    }

    exec(&db, "CREATE COLLECTION docs").await;
    let drop_missing = failure(&db, "DROP TYPEGUARD ON docs").await;
    assert_eq!(
        drop_missing.code(),
        ErrorCode::UNDEFINED_OBJECT,
        "{drop_missing}"
    );
    exec(&db, "DROP TYPEGUARD IF EXISTS ON docs").await;

    exec(&db, "CREATE TYPEGUARD ON docs (title STRING REQUIRED)").await;
    let dup_create = failure(&db, "CREATE TYPEGUARD ON docs (other INT)").await;
    assert_eq!(dup_create.code(), ErrorCode::ALREADY_EXISTS, "{dup_create}");

    let dup_alter = failure(&db, "ALTER TYPEGUARD ON docs ADD title STRING").await;
    assert_eq!(dup_alter.code(), ErrorCode::ALREADY_EXISTS, "{dup_alter}");

    let drop_absent_field = failure(&db, "ALTER TYPEGUARD ON docs DROP nonexistent").await;
    assert_eq!(
        drop_absent_field.code(),
        ErrorCode::UNDEFINED_OBJECT,
        "{drop_absent_field}"
    );
}

#[tokio::test]
async fn deterministic_default_and_value_expressions_are_accepted() {
    let db = open().await;
    exec(&db, "CREATE COLLECTION posts").await;

    exec(
        &db,
        "CREATE TYPEGUARD ON posts (
            title STRING REQUIRED,
            status STRING DEFAULT 'draft',
            score INT DEFAULT 0,
            offset_val INT DEFAULT -1,
            slug STRING VALUE LOWER(REPLACE(title, ' ', '-'))
        )",
    )
    .await;

    assert_eq!(stored_guard_count(&db, "posts").await, 5);
    exec(
        &db,
        "ALTER TYPEGUARD ON posts ADD summary STRING DEFAULT COALESCE(status, 'none')",
    )
    .await;
    assert_eq!(stored_guard_count(&db, "posts").await, 6);
}

#[tokio::test]
async fn crdt_collection_refuses_default_and_value_while_accepting_required_type_check() {
    let db = open().await;
    exec(&db, "CREATE COLLECTION crdt_docs WITH (crdt=true)").await;

    for stmt in [
        "CREATE TYPEGUARD ON crdt_docs (status STRING DEFAULT 'draft')",
        "CREATE TYPEGUARD ON crdt_docs (slug STRING VALUE LOWER(title))",
    ] {
        let err = failure(&db, stmt).await;
        assert_eq!(err.code(), ErrorCode::SQL_NOT_ENABLED, "{stmt}: {err}");
        assert_eq!(stored_guard_count(&db, "crdt_docs").await, 0);
    }

    exec(
        &db,
        "CREATE TYPEGUARD ON crdt_docs (
            title STRING REQUIRED CHECK (LENGTH(title) > 0),
            status STRING CHECK (status IN ('open', 'closed'))
        )",
    )
    .await;
    assert_eq!(stored_guard_count(&db, "crdt_docs").await, 2);

    let alter_default = failure(
        &db,
        "ALTER TYPEGUARD ON crdt_docs ADD note STRING DEFAULT 'hi'",
    )
    .await;
    assert_eq!(
        alter_default.code(),
        ErrorCode::SQL_NOT_ENABLED,
        "{alter_default}"
    );
    let alter_value = failure(
        &db,
        "ALTER TYPEGUARD ON crdt_docs ADD slug STRING VALUE LOWER(title)",
    )
    .await;
    assert_eq!(
        alter_value.code(),
        ErrorCode::SQL_NOT_ENABLED,
        "{alter_value}"
    );
    assert_eq!(stored_guard_count(&db, "crdt_docs").await, 2);
}
