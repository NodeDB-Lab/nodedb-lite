// SPDX-License-Identifier: Apache-2.0

//! Typmod and DEFAULT DDL gates across every engine in NodeDB-Lite.
//!
//! Every engine (`document`, `strict`, `kv`, `columnar`, `spatial`,
//! `timeseries`), `ALTER TABLE ... ADD COLUMN`, and `CONVERT ... TO strict /
//! columnar` must refuse bad typmods, bad `DEFAULT`s, and malformed
//! `GENERATED` clauses with Origin's error codes and persist nothing.

use std::sync::Arc;

use nodedb_client::NodeDb;
use nodedb_lite::{NodeDbLite, PagedbStorageMem};
use nodedb_types::error::{ErrorCode, NodeDbError};
use nodedb_types::value::Value;

type Db = Arc<NodeDbLite<PagedbStorageMem>>;

const COMMON_MATRIX: &[(&str, ErrorCode)] = &[
    ("v DECIMAL(1001,0)", ErrorCode::DATA_EXCEPTION),
    ("v NUMERIC(5,6)", ErrorCode::DATA_EXCEPTION),
    ("v DECIMAL(29,0)", ErrorCode::DATA_EXCEPTION),
    ("v DECIMAL(a,2)", ErrorCode::BAD_REQUEST),
    ("v INT GENERATED ALWAYS AS (n +)", ErrorCode::BAD_REQUEST),
    ("v SMALLINT DEFAULT 999999", ErrorCode::OVERFLOW),
    (
        "v TIMESTAMP DEFAULT 'not a date'",
        ErrorCode::DATATYPE_MISMATCH,
    ),
    (
        "v INT DEFAULT 'abc'",
        ErrorCode::INVALID_TEXT_REPRESENTATION,
    ),
    (
        "v TEXT DEFAULT no_such_fn('x')",
        ErrorCode::UNDEFINED_FUNCTION,
    ),
    ("v TEXT DEFAULT LOWER(other)", ErrorCode::SQL_NOT_ENABLED),
];

const TYPED_ONLY_MATRIX: &[(&str, ErrorCode)] = &[
    ("v DATETIME", ErrorCode::BAD_REQUEST),
    ("v VECTOR(0)", ErrorCode::BAD_REQUEST),
    ("v VARCHAR(0)", ErrorCode::BAD_REQUEST),
    ("v INT DEFAULT", ErrorCode::BAD_REQUEST),
];

async fn open() -> Db {
    let storage = PagedbStorageMem::open_in_memory()
        .await
        .expect("open in-memory storage");
    NodeDbLite::open(storage).await.expect("open NodeDbLite")
}

async fn exec(db: &Db, sql: &str) {
    db.execute_sql(sql, &[])
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
}

async fn failure(db: &Db, sql: &str) -> NodeDbError {
    db.execute_sql(sql, &[])
        .await
        .err()
        .unwrap_or_else(|| panic!("{sql}: expected failure"))
}

async fn assert_nothing_persisted(db: &Db, name: &str) {
    let metas = db.list_collections().await.expect("list_collections");
    assert!(
        !metas.iter().any(|m| m.name == name),
        "failed DDL persisted meta for '{name}'"
    );
    assert!(
        db.strict_engine().schema(name).is_none(),
        "failed DDL persisted strict schema for '{name}'"
    );
    assert!(
        db.columnar_engine()
            .schema(name)
            .expect("columnar schema lookup")
            .is_none(),
        "failed DDL persisted columnar schema for '{name}'"
    );
}

async fn check_create_matrix(
    db: &Db,
    prefix: &str,
    build_sql: impl Fn(&str, &str) -> String,
    include_typed_only: bool,
) {
    let cases = COMMON_MATRIX.iter().chain(if include_typed_only {
        TYPED_ONLY_MATRIX.iter()
    } else {
        [].iter()
    });
    for (idx, (col_def, expected)) in cases.enumerate() {
        let name = format!("{prefix}_{idx}");
        let sql = build_sql(&name, col_def);
        let err = failure(db, &sql).await;
        assert_eq!(err.code(), *expected, "{sql}: {err}");
        assert_nothing_persisted(db, &name).await;
    }
}

#[tokio::test]
async fn create_gates_hold_on_document_and_typed_engines() {
    let db = open().await;

    check_create_matrix(
        &db,
        "doc_gate",
        |name, col| format!("CREATE COLLECTION {name} (id TEXT PRIMARY KEY, {col})"),
        false,
    )
    .await;

    check_create_matrix(
        &db,
        "strict_gate",
        |name, col| {
            format!(
                "CREATE COLLECTION {name} (id BIGINT PRIMARY KEY, {col}) WITH (engine='strict')"
            )
        },
        true,
    )
    .await;

    check_create_matrix(
        &db,
        "kv_gate",
        |name, col| {
            format!("CREATE COLLECTION {name} (id TEXT PRIMARY KEY, {col}) WITH (engine='kv')")
        },
        true,
    )
    .await;

    check_create_matrix(
        &db,
        "col_gate",
        |name, col| {
            format!(
                "CREATE COLLECTION {name} (id BIGINT PRIMARY KEY, {col}) WITH (engine='columnar')"
            )
        },
        true,
    )
    .await;

    check_create_matrix(
        &db,
        "spatial_gate",
        |name, col| {
            format!(
                "CREATE COLLECTION {name} (id BIGINT PRIMARY KEY, loc GEOMETRY, {col}) \
                 WITH (engine='columnar', profile='spatial')"
            )
        },
        true,
    )
    .await;

    check_create_matrix(
        &db,
        "ts_gate",
        |name, col| format!("CREATE TIMESERIES COLLECTION {name} (ts TIMESTAMP NOT NULL, {col})"),
        true,
    )
    .await;
}

#[tokio::test]
async fn duplicate_columns_on_strict_and_columnar_are_bad_request_and_persist_nothing() {
    let db = open().await;
    for (name, engine) in [("dup_strict", "strict"), ("dup_col", "columnar")] {
        let sql = format!(
            "CREATE COLLECTION {name} (id BIGINT PRIMARY KEY, x INT, x TEXT) WITH (engine='{engine}')"
        );
        let err = failure(&db, &sql).await;
        assert_eq!(err.code(), ErrorCode::BAD_REQUEST, "{sql}: {err}");
        assert_nothing_persisted(&db, name).await;
    }
}

#[tokio::test]
async fn alter_add_column_enforces_gates_and_leaves_schemas_unchanged() {
    let db = open().await;

    exec(
        &db,
        "CREATE COLLECTION alt_strict (id BIGINT PRIMARY KEY, n INT) WITH (engine='strict')",
    )
    .await;
    exec(
        &db,
        "CREATE COLLECTION alt_col (id BIGINT PRIMARY KEY, n INT) WITH (engine='columnar')",
    )
    .await;

    let strict_cols_before = db
        .strict_engine()
        .schema("alt_strict")
        .expect("strict schema")
        .columns
        .len();
    let col_cols_before = db
        .columnar_engine()
        .schema("alt_col")
        .expect("columnar schema lookup")
        .expect("columnar schema")
        .columns
        .len();

    for (col_def, expected) in COMMON_MATRIX.iter().chain(TYPED_ONLY_MATRIX.iter()) {
        for table in ["alt_strict", "alt_col"] {
            let sql = format!("ALTER TABLE {table} ADD COLUMN {col_def}");
            let err = failure(&db, &sql).await;
            assert_eq!(err.code(), *expected, "{sql}: {err}");
        }
    }

    assert_eq!(
        db.strict_engine()
            .schema("alt_strict")
            .expect("strict schema")
            .columns
            .len(),
        strict_cols_before
    );
    assert_eq!(
        db.columnar_engine()
            .schema("alt_col")
            .expect("columnar schema lookup")
            .expect("columnar schema")
            .columns
            .len(),
        col_cols_before
    );
}

#[tokio::test]
async fn convert_to_strict_and_columnar_enforce_gates_and_preserve_source() {
    let db = open().await;

    exec(
        &db,
        "CREATE COLLECTION conv_src (id TEXT PRIMARY KEY, label TEXT)",
    )
    .await;
    exec(
        &db,
        "INSERT INTO conv_src (id, label) VALUES ('k1', 'keep')",
    )
    .await;

    for target in ["strict", "columnar"] {
        for (col_def, expected) in COMMON_MATRIX.iter().chain(TYPED_ONLY_MATRIX.iter()) {
            let sql =
                format!("CONVERT COLLECTION conv_src TO {target} (id TEXT PRIMARY KEY, {col_def})");
            let err = failure(&db, &sql).await;
            assert_eq!(err.code(), *expected, "{sql}: {err}");
        }
    }

    assert!(db.strict_engine().schema("conv_src").is_none());
    assert!(
        db.columnar_engine()
            .schema("conv_src")
            .expect("columnar schema lookup")
            .is_none()
    );
    let meta = db
        .list_collections()
        .await
        .expect("list_collections")
        .into_iter()
        .find(|m| m.name == "conv_src")
        .expect("conv_src meta kept");
    assert_eq!(meta.collection_type, "document");

    let rows = db
        .execute_sql("SELECT id, label FROM conv_src", &[])
        .await
        .expect("select conv_src")
        .rows;
    assert_eq!(
        rows,
        vec![vec![
            Value::String("k1".into()),
            Value::String("keep".into())
        ]]
    );
}

#[tokio::test]
async fn timeseries_quoted_paren_default_creates_and_materializes() {
    let db = open().await;

    exec(
        &db,
        "CREATE TIMESERIES COLLECTION ts_quoted (
            ts TIMESTAMP NOT NULL,
            note TEXT DEFAULT 'a)b',
            val FLOAT64
        ) PARTITION BY TIME(1h)",
    )
    .await;
    exec(
        &db,
        "INSERT INTO ts_quoted (ts, val) VALUES ('2026-01-01 00:00:00', 1.5)",
    )
    .await;

    let rows = db
        .execute_sql("SELECT note FROM ts_quoted", &[])
        .await
        .expect("select ts_quoted")
        .rows;
    assert_eq!(rows, vec![vec![Value::String("a)b".into())]]);
}
