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
//! Every write re-types a value stored under a declared integer, float or
//! decimal column, literal and computed alike. A `DECIMAL(p,s)` value rounds
//! to `s` digits. A value past the declared precision or width fails with
//! `22003`, and the row keeps its value.
//!
//! A `GENERATED ALWAYS AS (expr)` column is computed on every write. A
//! write that supplies or assigns one fails with `428C9`. An UPDATE of a
//! field the expression reads recomputes it. An expression error fails the
//! write. A `WITH (crdt=true)` collection refuses a generated column at the
//! `CREATE` with `0A000`.
//!
//! Run with:
//!   cargo nextest run -p nodedb-lite --test sql_schemaless_fields

use std::path::Path;
use std::sync::Arc;

use nodedb_client::NodeDb;
use nodedb_lite::{Encryption, NodeDbLite, PagedbStorageDefault};
use nodedb_types::document::Document;
use nodedb_types::error::{ErrorCode, ErrorDetails, NodeDbError};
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
    stored_meta(db, name).await.map(|meta| meta.fields)
}

/// The stored metadata of collection `name`, `None` when it does not exist.
async fn stored_meta(db: &Db, name: &str) -> Option<nodedb_lite::nodedb::CollectionMeta> {
    db.list_collections()
        .await
        .expect("list_collections")
        .into_iter()
        .find(|meta| meta.name == name)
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

    let mut expected_after_insert = declared_fields();
    expected_after_insert.push(("extra".to_string(), "any".to_string()));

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
        assert_eq!(stored_fields(&db, NAME).await, Some(declared_fields()));
        exec(
            &db,
            &format!("INSERT INTO {NAME} (id, n, extra) VALUES ('r1', 5, 7)"),
        )
        .await;
        assert_eq!(
            stored_fields(&db, NAME).await,
            Some(expected_after_insert.clone())
        );
        assert_declared_types_hold(&db).await;
        db.flush().await.expect("flush");
        db.shutdown().await;
    }

    let db = open(&path).await;
    assert_eq!(stored_fields(&db, NAME).await, Some(expected_after_insert));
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

/// A fresh database in its own directory. The directory lives as long as
/// the returned guard.
async fn fresh(name: &str) -> (tempfile::TempDir, Db) {
    let dir = tempfile::tempdir().expect("tempdir");
    let db = open(&dir.path().join(format!("{name}.db"))).await;
    (dir, db)
}

/// A schemaless collection `name` keyed by `id` with a `v` column of
/// `declared` type.
async fn create_v(db: &Db, name: &str, declared: &str) {
    exec(
        db,
        &format!(
            "CREATE COLLECTION {name} (id STRING PRIMARY KEY, v {declared}) \
             WITH (engine='document_schemaless')"
        ),
    )
    .await;
}

/// The single cell `query` returns.
async fn cell(db: &Db, query: &str) -> Value {
    let result = db
        .execute_sql(query, &[])
        .await
        .unwrap_or_else(|e| panic!("{query}: {e}"));
    assert_eq!(result.rows.len(), 1, "{query}: {:?}", result.rows);
    result.rows[0][0].clone()
}

/// A numeric cell as the text PostgreSQL renders it.
fn text_of(value: &Value) -> String {
    match value {
        Value::Decimal(d) => d.to_string(),
        Value::Integer(i) => i.to_string(),
        Value::Float(f) => f.to_string(),
        Value::String(s) => s.clone(),
        other => format!("{other:?}"),
    }
}

/// The `v` of row `'a'` of `name`, as text.
async fn read_v(db: &Db, name: &str) -> String {
    text_of(&cell(db, &format!("SELECT v FROM {name} WHERE id = 'a'")).await)
}

/// Assert `statement` fails with SQLSTATE 22003.
async fn assert_out_of_range(db: &Db, statement: &str) {
    let error = failure(db, statement).await;
    assert_eq!(error.code(), ErrorCode::OVERFLOW, "{statement}: {error}");
}

/// A value with more integer digits than `DECIMAL(5,2)` holds is refused as
/// numeric value out of range, on INSERT, UPDATE and UPSERT.
#[tokio::test]
async fn decimal_past_declared_precision_is_22003() {
    let (_dir, db) = fresh("dec_range").await;
    create_v(&db, "dec_range", "DECIMAL(5,2)").await;
    assert_out_of_range(
        &db,
        "INSERT INTO dec_range (id, v) VALUES ('a', 123456.789)",
    )
    .await;
    exec(&db, "INSERT INTO dec_range (id, v) VALUES ('a', 1.5)").await;
    assert_out_of_range(&db, "UPDATE dec_range SET v = 123456.789 WHERE id = 'a'").await;
    assert_out_of_range(
        &db,
        "UPSERT INTO dec_range (id, v) VALUES ('a', 123456.789)",
    )
    .await;
    assert_eq!(read_v(&db, "dec_range").await, "1.50");
    db.shutdown().await;
}

/// A value with more fractional digits than the declared scale rounds half
/// away from zero, and reads back at the declared scale.
#[tokio::test]
async fn decimal_rounds_to_declared_scale() {
    let (_dir, db) = fresh("dec_round").await;
    create_v(&db, "dec_round", "DECIMAL(5,2)").await;
    exec(&db, "INSERT INTO dec_round (id, v) VALUES ('a', 1.005)").await;
    assert_eq!(read_v(&db, "dec_round").await, "1.01");
    exec(&db, "UPDATE dec_round SET v = 2.675 WHERE id = 'a'").await;
    assert_eq!(read_v(&db, "dec_round").await, "2.68");
    db.shutdown().await;
}

/// A plain `DECIMAL` has no digit limit and keeps every digit it is given.
#[tokio::test]
async fn plain_decimal_keeps_every_digit() {
    let (_dir, db) = fresh("dec_plain").await;
    let wide = "1234567890123456789.123456789";
    create_v(&db, "dec_plain", "DECIMAL").await;
    exec(
        &db,
        &format!("INSERT INTO dec_plain (id, v) VALUES ('a', {wide})"),
    )
    .await;
    assert_eq!(read_v(&db, "dec_plain").await, wide);
    db.shutdown().await;
}

/// A computed value past `DECIMAL(5,2)` is refused with 22003, on `UPDATE`
/// and on the conflict branch of an upsert, and the row keeps its value.
#[tokio::test]
async fn computed_decimal_past_declared_precision_is_22003() {
    let (_dir, db) = fresh("dec_computed_range").await;
    create_v(&db, "dec_computed_range", "DECIMAL(5,2)").await;
    exec(
        &db,
        "INSERT INTO dec_computed_range (id, v) VALUES ('a', 1.5)",
    )
    .await;
    assert_out_of_range(
        &db,
        "UPDATE dec_computed_range SET v = v * 1000 WHERE id = 'a'",
    )
    .await;
    assert_out_of_range(
        &db,
        "INSERT INTO dec_computed_range (id, v) VALUES ('a', 0) \
         ON CONFLICT (id) DO UPDATE SET v = v * 1000",
    )
    .await;
    assert_eq!(read_v(&db, "dec_computed_range").await, "1.50");
    db.shutdown().await;
}

/// A computed value with more fractional digits than the declared scale
/// rounds to it.
#[tokio::test]
async fn computed_decimal_rounds_to_declared_scale() {
    let (_dir, db) = fresh("dec_computed_round").await;
    create_v(&db, "dec_computed_round", "DECIMAL(5,2)").await;
    exec(
        &db,
        "INSERT INTO dec_computed_round (id, v) VALUES ('a', 1)",
    )
    .await;
    exec(
        &db,
        "UPDATE dec_computed_round SET v = v / 3 WHERE id = 'a'",
    )
    .await;
    assert_eq!(read_v(&db, "dec_computed_round").await, "0.33");
    db.shutdown().await;
}

/// `INSERT ... SELECT` copies a value with more fractional digits than the
/// target's declared scale, and the target stores it rounded. A copied value
/// past the target's precision is refused with 22003.
#[tokio::test]
async fn insert_select_rounds_to_declared_scale() {
    let (_dir, db) = fresh("dec_copy").await;
    create_v(&db, "dec_copy_src", "DECIMAL").await;
    exec(&db, "INSERT INTO dec_copy_src (id, v) VALUES ('a', 1.005)").await;
    create_v(&db, "dec_copy", "DECIMAL(5,2)").await;
    exec(&db, "INSERT INTO dec_copy SELECT * FROM dec_copy_src").await;
    assert_eq!(read_v(&db, "dec_copy").await, "1.01");

    exec(
        &db,
        "INSERT INTO dec_copy_src (id, v) VALUES ('b', 123456.789)",
    )
    .await;
    create_v(&db, "dec_copy_narrow", "DECIMAL(5,2)").await;
    assert_out_of_range(
        &db,
        "INSERT INTO dec_copy_narrow SELECT * FROM dec_copy_src",
    )
    .await;
    db.shutdown().await;
}

/// A computed value past a declared `INT2` is refused with 22003, and the row
/// keeps its value.
#[tokio::test]
async fn computed_value_past_int2_is_22003() {
    let (_dir, db) = fresh("int2_computed").await;
    create_v(&db, "int2_computed", "INT2").await;
    exec(&db, "INSERT INTO int2_computed (id, v) VALUES ('a', 1)").await;
    assert_out_of_range(&db, "UPDATE int2_computed SET v = v + 39999 WHERE id = 'a'").await;
    assert_eq!(read_v(&db, "int2_computed").await, "1");
    db.shutdown().await;
}

/// A declared `REAL` stores a float and a declared `INT` an integer, on
/// INSERT and on UPDATE.
#[tokio::test]
async fn schemaless_declared_numeric_widths_round_trip_at_their_widths() {
    let (_dir, db) = fresh("schemaless_widths").await;
    exec(
        &db,
        "CREATE COLLECTION schemaless_widths (id TEXT PRIMARY KEY, r REAL, n INT)",
    )
    .await;
    exec(
        &db,
        "INSERT INTO schemaless_widths (id, r, n) VALUES ('r1', 1.5, 7)",
    )
    .await;
    assert_eq!(
        cell(&db, "SELECT r FROM schemaless_widths WHERE id = 'r1'").await,
        Value::Float(1.5)
    );
    assert_eq!(
        cell(&db, "SELECT n FROM schemaless_widths WHERE id = 'r1'").await,
        Value::Integer(7)
    );
    db.shutdown().await;
}

/// `DOUBLE` stays a float and `BIGINT` stays a 64-bit integer.
#[tokio::test]
async fn schemaless_wide_numeric_columns_are_untouched() {
    let (_dir, db) = fresh("schemaless_wide").await;
    exec(
        &db,
        "CREATE COLLECTION schemaless_wide (id TEXT PRIMARY KEY, d DOUBLE, big BIGINT)",
    )
    .await;
    exec(
        &db,
        "INSERT INTO schemaless_wide (id, d, big) VALUES ('r1', 2.25, 9000000000)",
    )
    .await;
    assert_eq!(
        cell(&db, "SELECT d FROM schemaless_wide WHERE id = 'r1'").await,
        Value::Float(2.25)
    );
    assert_eq!(
        cell(&db, "SELECT big FROM schemaless_wide WHERE id = 'r1'").await,
        Value::Integer(9_000_000_000)
    );
    db.shutdown().await;
}

/// An UPDATE of a declared `REAL` and `INT` with fractional and integer
/// literals stores a float and an integer.
#[tokio::test]
async fn schemaless_update_preserves_declared_numeric_widths() {
    let (_dir, db) = fresh("schemaless_update_widths").await;
    exec(
        &db,
        "CREATE COLLECTION schemaless_update_widths (id TEXT PRIMARY KEY, r REAL, n INT)",
    )
    .await;
    exec(
        &db,
        "INSERT INTO schemaless_update_widths (id, r, n) VALUES ('r1', 1.5, 7)",
    )
    .await;
    exec(
        &db,
        "UPDATE schemaless_update_widths SET r = 2.5, n = 8 WHERE id = 'r1'",
    )
    .await;
    assert_eq!(
        cell(
            &db,
            "SELECT r FROM schemaless_update_widths WHERE id = 'r1'"
        )
        .await,
        Value::Float(2.5)
    );
    assert_eq!(
        cell(
            &db,
            "SELECT n FROM schemaless_update_widths WHERE id = 'r1'"
        )
        .await,
        Value::Integer(8)
    );
    db.shutdown().await;
}

/// A schemaless MERGE target with an `n INT` and an `at TIMESTAMP` column.
async fn create_merge_pair(db: &Db, target: &str, source: &str) {
    exec(
        db,
        &format!(
            "CREATE COLLECTION {target} (id TEXT PRIMARY KEY, n INT, at TIMESTAMP) \
             WITH (engine='document_schemaless')"
        ),
    )
    .await;
    exec(
        db,
        &format!(
            "CREATE COLLECTION {source} (id TEXT PRIMARY KEY) \
             WITH (engine='document_schemaless')"
        ),
    )
    .await;
}

/// Whether `value` is the instant `millis` milliseconds past the epoch.
fn is_instant(value: &Value, millis: i64) -> bool {
    matches!(value, Value::NaiveDateTime(at) | Value::DateTime(at) if at.unix_millis() == millis)
}

/// `MERGE ... WHEN NOT MATCHED THEN INSERT` stores a text literal into
/// `n INT` as an integer and an epoch-millisecond literal into
/// `at TIMESTAMP` as that instant.
#[tokio::test]
async fn merge_insert_literals_take_the_declared_column_types_document_schemaless() {
    let (_dir, db) = fresh("merge_insert").await;
    create_merge_pair(&db, "merge_typed_target", "merge_typed_source").await;
    exec(&db, "INSERT INTO merge_typed_source (id) VALUES ('1')").await;
    exec(
        &db,
        "MERGE INTO merge_typed_target AS t \
         USING (SELECT id FROM merge_typed_source) AS s ON t.id = s.id \
         WHEN NOT MATCHED THEN INSERT (id, n, at) VALUES (s.id, '1', 1583402400000)",
    )
    .await;
    assert_eq!(
        cell(&db, "SELECT n FROM merge_typed_target").await,
        Value::Integer(1)
    );
    let at = cell(&db, "SELECT at FROM merge_typed_target").await;
    assert!(is_instant(&at, 1_583_402_400_000), "{at:?}");
    assert_eq!(
        cell(&db, "SELECT n * 2 FROM merge_typed_target").await,
        Value::Integer(2)
    );
    db.shutdown().await;
}

/// `MERGE ... WHEN MATCHED THEN UPDATE SET` coerces its literals on the row
/// it rewrites.
#[tokio::test]
async fn merge_update_literals_take_the_declared_column_types_document_schemaless() {
    let (_dir, db) = fresh("merge_update").await;
    create_merge_pair(&db, "merge_upd_target", "merge_upd_source").await;
    exec(
        &db,
        "INSERT INTO merge_upd_target (id, n, at) VALUES ('1', 0, 1583402400000)",
    )
    .await;
    exec(&db, "INSERT INTO merge_upd_source (id) VALUES ('1')").await;
    exec(
        &db,
        "MERGE INTO merge_upd_target AS t \
         USING (SELECT id FROM merge_upd_source) AS s ON t.id = s.id \
         WHEN MATCHED THEN UPDATE SET n = '2', at = 1583402400001",
    )
    .await;
    let at = cell(&db, "SELECT at FROM merge_upd_target").await;
    assert!(is_instant(&at, 1_583_402_400_001), "{at:?}");
    assert_eq!(
        cell(&db, "SELECT n * 2 FROM merge_upd_target").await,
        Value::Integer(4)
    );
    db.shutdown().await;
}

/// A literal the declared column type cannot hold is refused on a MERGE
/// INSERT arm and a MERGE UPDATE arm. Text that spells no integer fails with
/// `22P02`. A value of the wrong type names its column.
#[tokio::test]
async fn merge_refuses_a_literal_the_column_cannot_hold() {
    let (_dir, db) = fresh("merge_bad").await;
    create_merge_pair(&db, "merge_bad_target", "merge_bad_source").await;
    exec(&db, "INSERT INTO merge_bad_source (id) VALUES ('1')").await;
    let error = failure(
        &db,
        "MERGE INTO merge_bad_target AS t \
         USING (SELECT id FROM merge_bad_source) AS s ON t.id = s.id \
         WHEN NOT MATCHED THEN INSERT (id, n, at) VALUES (s.id, 'abc', 1583402400000)",
    )
    .await;
    assert_eq!(
        error.code(),
        ErrorCode::INVALID_TEXT_REPRESENTATION,
        "{error}"
    );
    assert!(
        error
            .message()
            .contains("invalid input syntax for type integer: \"abc\""),
        "{error}"
    );

    exec(
        &db,
        "INSERT INTO merge_bad_target (id, n, at) VALUES ('1', 0, 1583402400000)",
    )
    .await;
    let error = failure(
        &db,
        "MERGE INTO merge_bad_target AS t \
         USING (SELECT id FROM merge_bad_source) AS s ON t.id = s.id \
         WHEN MATCHED THEN UPDATE SET at = true",
    )
    .await;
    assert!(error.message().contains("'at'"), "{error}");
    db.shutdown().await;
}

/// A declared `SMALLINT` refuses `40000` on INSERT, on a literal UPDATE and
/// on a computed UPDATE, and the row keeps its value. A declared `REAL`
/// refuses `1e39`.
#[tokio::test]
async fn declared_width_refuses_literal_and_computed_writes() {
    let (_dir, db) = fresh("dw_small").await;
    create_v(&db, "dw_small", "SMALLINT").await;
    exec(&db, "INSERT INTO dw_small (id, v) VALUES ('a', 1)").await;
    assert_out_of_range(&db, "INSERT INTO dw_small (id, v) VALUES ('b', 40000)").await;
    assert_out_of_range(&db, "UPDATE dw_small SET v = 40000 WHERE id = 'a'").await;
    assert_out_of_range(&db, "UPDATE dw_small SET v = v + 39999 WHERE id = 'a'").await;
    assert_eq!(read_v(&db, "dw_small").await, "1");
    assert!(
        keys(&db, "SELECT id FROM dw_small WHERE id = 'b'")
            .await
            .is_empty(),
        "the refused INSERT stores no row"
    );

    create_v(&db, "dw_real", "REAL").await;
    exec(&db, "INSERT INTO dw_real (id, v) VALUES ('a', 1.5)").await;
    assert_out_of_range(&db, "INSERT INTO dw_real (id, v) VALUES ('b', 1e39)").await;
    assert_out_of_range(&db, "UPDATE dw_real SET v = 1e39 WHERE id = 'a'").await;
    assert_eq!(read_v(&db, "dw_real").await, "1.5");
    db.shutdown().await;
}

/// `document_put` re-types its declared fields as SQL does: a decimal
/// rounds to its declared scale, and a value past a declared width refuses
/// the put and stores nothing.
#[tokio::test]
async fn document_put_meets_the_declared_types() {
    let (_dir, db) = fresh("api_put").await;
    exec(
        &db,
        "CREATE COLLECTION api_put (id TEXT PRIMARY KEY, d DECIMAL(5,2), n SMALLINT, r REAL)",
    )
    .await;
    let mut doc = Document::new("a");
    doc.set(
        "d",
        Value::Decimal("1.005".parse().expect("decimal literal")),
    );
    doc.set("n", Value::Integer(7));
    doc.set("r", Value::Integer(2));
    doc.set("extra", Value::String("kept".into()));
    db.document_put("api_put", doc).await.expect("document_put");
    let stored = db
        .document_get("api_put", "a")
        .await
        .expect("document_get")
        .expect("the row");
    assert_eq!(stored.fields.get("d").map(text_of).as_deref(), Some("1.01"));
    assert_eq!(stored.fields.get("n"), Some(&Value::Integer(7)));
    assert_eq!(stored.fields.get("r"), Some(&Value::Float(2.0)));
    assert_eq!(
        stored.fields.get("extra"),
        Some(&Value::String("kept".into()))
    );

    let mut wide = Document::new("b");
    wide.set("n", Value::Integer(40000));
    let error = db
        .document_put("api_put", wide)
        .await
        .expect_err("40000 is past SMALLINT");
    assert_eq!(error.code(), ErrorCode::OVERFLOW, "{error}");
    assert!(
        db.document_get("api_put", "b")
            .await
            .expect("document_get")
            .is_none(),
        "the refused put stores no row"
    );
    db.shutdown().await;
}

/// A collection whose fields are declared after its first write meets the
/// declared types on its next write, and a re-created collection meets its
/// new declaration.
#[tokio::test]
async fn a_changed_declaration_reaches_the_next_write() {
    let (_dir, db) = fresh("late").await;
    let mut early = Document::new("a");
    early.set("n", Value::Integer(40000));
    db.document_put("late", early)
        .await
        .expect("an undeclared field is stored as given");
    db.create_collection("late", &[("n".to_string(), "SMALLINT".to_string())])
        .await
        .expect("create_collection");
    let mut wide = Document::new("b");
    wide.set("n", Value::Integer(40000));
    let error = db
        .document_put("late", wide)
        .await
        .expect_err("40000 is past the declared SMALLINT");
    assert_eq!(error.code(), ErrorCode::OVERFLOW, "{error}");

    create_v(&db, "recreated", "SMALLINT").await;
    exec(&db, "INSERT INTO recreated (id, v) VALUES ('a', 1)").await;
    assert_out_of_range(&db, "UPDATE recreated SET v = v + 39999 WHERE id = 'a'").await;
    exec(&db, "DROP COLLECTION recreated").await;
    create_v(&db, "recreated", "BIGINT").await;
    exec(&db, "INSERT INTO recreated (id, v) VALUES ('a', 1)").await;
    exec(&db, "UPDATE recreated SET v = v + 39999 WHERE id = 'a'").await;
    assert_eq!(read_v(&db, "recreated").await, "40000");
    db.shutdown().await;
}

/// Inside a transaction block a computed value rounds to its declared
/// scale, and a computed value past the declared precision fails the
/// statement and leaves the committed row as it was.
#[tokio::test]
async fn a_transaction_block_meets_the_declared_types() {
    let (_dir, db) = fresh("txn_dec").await;
    create_v(&db, "txn_dec", "DECIMAL(5,2)").await;
    {
        let mut session = db.session();
        for statement in [
            "BEGIN",
            "INSERT INTO txn_dec (id, v) VALUES ('a', 1)",
            "UPDATE txn_dec SET v = v / 3 WHERE id = 'a'",
            "COMMIT",
        ] {
            session
                .execute_sql(statement, &[])
                .await
                .unwrap_or_else(|e| panic!("{statement}: {e}"));
        }
    }
    assert_eq!(read_v(&db, "txn_dec").await, "0.33");
    {
        let mut session = db.session();
        session.execute_sql("BEGIN", &[]).await.expect("BEGIN");
        let error = session
            .execute_sql("UPDATE txn_dec SET v = v * 100000 WHERE id = 'a'", &[])
            .await
            .expect_err("33000 is past DECIMAL(5,2)");
        assert_eq!(error.code(), ErrorCode::OVERFLOW, "{error}");
        session
            .execute_sql("ROLLBACK", &[])
            .await
            .expect("ROLLBACK");
    }
    assert_eq!(read_v(&db, "txn_dec").await, "0.33");
    db.shutdown().await;
}

/// A schemaless collection `name` whose `tax` is generated from `price`.
async fn create_generated(db: &Db, name: &str) {
    exec(
        db,
        &format!(
            "CREATE COLLECTION {name} (id TEXT PRIMARY KEY, price FLOAT, \
             tax FLOAT GENERATED ALWAYS AS (price * 0.1)) \
             WITH (engine='document_schemaless')"
        ),
    )
    .await;
}

/// Assert `error` is the `428C9` refusal of a write to a generated column.
fn assert_generated_always(error: &NodeDbError, context: &str) {
    assert_eq!(
        error.code(),
        ErrorCode::CONSTRAINT_VIOLATION,
        "{context}: {error}"
    );
    assert!(
        matches!(
            error.details(),
            ErrorDetails::ConstraintViolation { constraint, .. } if constraint == "generated_always"
        ),
        "{context}: {error:?}"
    );
    assert!(error.message().contains("'tax'"), "{context}: {error}");
}

/// Assert `statement` fails with `428C9`.
async fn assert_refused_generated(db: &Db, statement: &str) {
    let error = failure(db, statement).await;
    assert_generated_always(&error, statement);
}

/// The `tax` of row `id` of `name`, as text.
async fn read_tax(db: &Db, name: &str, id: &str) -> String {
    text_of(&cell(db, &format!("SELECT tax FROM {name} WHERE id = '{id}'")).await)
}

/// The ids `name` stores, in order.
async fn ids(db: &Db, name: &str) -> Vec<String> {
    keys(db, &format!("SELECT id FROM {name} ORDER BY id")).await
}

/// INSERT, UPSERT and `INSERT ... SELECT` that name a generated column are
/// refused with `428C9`, and store nothing.
#[tokio::test]
async fn a_write_naming_a_generated_column_is_428c9() {
    let (_dir, db) = fresh("gen_refused").await;
    create_generated(&db, "gen_ins").await;
    assert_refused_generated(
        &db,
        "INSERT INTO gen_ins (id, price, tax) VALUES ('a', 10, 99)",
    )
    .await;
    assert!(ids(&db, "gen_ins").await.is_empty());

    create_generated(&db, "gen_ups").await;
    assert_refused_generated(
        &db,
        "UPSERT INTO gen_ups (id, price, tax) VALUES ('a', 10, 99)",
    )
    .await;
    assert!(ids(&db, "gen_ups").await.is_empty());

    create_generated(&db, "gen_sel").await;
    exec(
        &db,
        "CREATE COLLECTION gen_src (id TEXT PRIMARY KEY, price FLOAT, tax FLOAT)",
    )
    .await;
    exec(
        &db,
        "INSERT INTO gen_src (id, price, tax) VALUES ('s', 10, 99)",
    )
    .await;
    assert_refused_generated(
        &db,
        "INSERT INTO gen_sel (id, price, tax) SELECT id, price, tax FROM gen_src",
    )
    .await;
    assert!(ids(&db, "gen_sel").await.is_empty());
    db.shutdown().await;
}

/// An omitted generated column is computed from the row.
#[tokio::test]
async fn an_omitted_generated_column_is_computed() {
    let (_dir, db) = fresh("gen_ok").await;
    create_generated(&db, "gen_ok").await;
    exec(&db, "INSERT INTO gen_ok (id, price) VALUES ('a', 10)").await;
    let tax = read_tax(&db, "gen_ok", "a").await;
    assert!(tax.starts_with('1'), "tax must be computed: {tax}");
    db.shutdown().await;
}

/// An UPDATE that assigns a generated column is refused with `428C9`,
/// whether it names the row by key or by predicate, and whether or not a
/// row matches. The row keeps its computed value.
#[tokio::test]
async fn an_update_of_a_generated_column_is_428c9() {
    let (_dir, db) = fresh("gen_update").await;
    create_generated(&db, "gen_upd").await;
    exec(&db, "INSERT INTO gen_upd (id, price) VALUES ('a', 10)").await;
    for statement in [
        "UPDATE gen_upd SET tax = 5 WHERE id = 'a'",
        "UPDATE gen_upd SET tax = 5 WHERE price = 10",
        "UPDATE gen_upd SET tax = 5 WHERE id = 'missing'",
        "UPDATE gen_upd SET tax = 5 WHERE price = 99",
        "INSERT INTO gen_upd (id, price) VALUES ('a', 0) \
         ON CONFLICT (id) DO UPDATE SET tax = 5",
    ] {
        assert_refused_generated(&db, statement).await;
    }
    assert!(read_tax(&db, "gen_upd", "a").await.starts_with('1'));
    db.shutdown().await;
}

/// A write that changes a field the expression reads recomputes the
/// generated column: a point UPDATE, a predicate UPDATE, an upsert conflict
/// branch and an UPSERT that merges onto the stored row.
#[tokio::test]
async fn a_change_to_a_dependency_recomputes_the_generated_column() {
    let (_dir, db) = fresh("gen_recompute").await;
    create_generated(&db, "gen_dep").await;
    exec(&db, "INSERT INTO gen_dep (id, price) VALUES ('a', 10)").await;
    for (statement, want) in [
        ("UPDATE gen_dep SET price = 20 WHERE id = 'a'", '2'),
        ("UPDATE gen_dep SET price = 30 WHERE price = 20", '3'),
        (
            "INSERT INTO gen_dep (id, price) VALUES ('a', 0) \
             ON CONFLICT (id) DO UPDATE SET price = 40",
            '4',
        ),
        ("UPSERT INTO gen_dep (id, price) VALUES ('a', 50)", '5'),
    ] {
        exec(&db, statement).await;
        let tax = read_tax(&db, "gen_dep", "a").await;
        assert!(tax.starts_with(want), "{statement}: tax is {tax}");
    }
    db.shutdown().await;
}

/// A division by zero in a generated expression fails the INSERT and the
/// UPDATE, and the row keeps its value.
#[tokio::test]
async fn a_division_by_zero_fails_the_write() {
    let (_dir, db) = fresh("gen_div").await;
    exec(
        &db,
        "CREATE COLLECTION gen_div (id TEXT PRIMARY KEY, n INT, d INT, \
         q INT GENERATED ALWAYS AS (n / d)) WITH (engine='document_schemaless')",
    )
    .await;
    let error = failure(&db, "INSERT INTO gen_div (id, n, d) VALUES ('a', 1, 0)").await;
    assert_eq!(error.code(), ErrorCode::DIVISION_BY_ZERO, "{error}");
    assert!(ids(&db, "gen_div").await.is_empty());

    exec(&db, "INSERT INTO gen_div (id, n, d) VALUES ('a', 8, 2)").await;
    let error = failure(&db, "UPDATE gen_div SET d = 0 WHERE id = 'a'").await;
    assert_eq!(error.code(), ErrorCode::DIVISION_BY_ZERO, "{error}");
    assert_eq!(
        cell(&db, "SELECT q FROM gen_div WHERE id = 'a'").await,
        Value::Integer(4)
    );
    db.shutdown().await;
}

/// A MERGE that inserts or assigns a generated column is refused with
/// `428C9`. A MERGE insert that omits it computes it.
#[tokio::test]
async fn merge_meets_the_generated_column_rule() {
    let (_dir, db) = fresh("gen_merge").await;
    create_generated(&db, "gen_merge").await;
    exec(
        &db,
        "CREATE COLLECTION gen_merge_src (id TEXT PRIMARY KEY, price FLOAT) \
         WITH (engine='document_schemaless')",
    )
    .await;
    exec(
        &db,
        "INSERT INTO gen_merge_src (id, price) VALUES ('a', 10)",
    )
    .await;
    assert_refused_generated(
        &db,
        "MERGE INTO gen_merge AS t \
         USING (SELECT id, price FROM gen_merge_src) AS s ON t.id = s.id \
         WHEN NOT MATCHED THEN INSERT (id, price, tax) VALUES (s.id, s.price, 1)",
    )
    .await;
    assert!(ids(&db, "gen_merge").await.is_empty());

    exec(
        &db,
        "MERGE INTO gen_merge AS t \
         USING (SELECT id, price FROM gen_merge_src) AS s ON t.id = s.id \
         WHEN NOT MATCHED THEN INSERT (id, price) VALUES (s.id, s.price)",
    )
    .await;
    assert!(read_tax(&db, "gen_merge", "a").await.starts_with('1'));

    assert_refused_generated(
        &db,
        "MERGE INTO gen_merge AS t \
         USING (SELECT id FROM gen_merge_src) AS s ON t.id = s.id \
         WHEN MATCHED THEN UPDATE SET tax = 5",
    )
    .await;
    assert!(read_tax(&db, "gen_merge", "a").await.starts_with('1'));
    db.shutdown().await;
}

/// `document_put` computes an omitted generated column, and a put that
/// supplies one is refused with `428C9` and stores nothing.
#[tokio::test]
async fn document_put_meets_the_generated_column_rule() {
    let (_dir, db) = fresh("gen_put").await;
    create_generated(&db, "gen_put").await;
    let mut doc = Document::new("a");
    doc.set("price", Value::Float(10.0));
    db.document_put("gen_put", doc).await.expect("document_put");
    let stored = db
        .document_get("gen_put", "a")
        .await
        .expect("document_get")
        .expect("the row");
    let tax = stored.fields.get("tax").map(text_of).unwrap_or_default();
    assert!(tax.starts_with('1'), "tax must be computed: {tax}");

    let mut supplied = Document::new("b");
    supplied.set("price", Value::Float(10.0));
    supplied.set("tax", Value::Float(99.0));
    let error = db
        .document_put("gen_put", supplied)
        .await
        .expect_err("tax is generated");
    assert_generated_always(&error, "document_put");
    assert!(
        db.document_get("gen_put", "b")
            .await
            .expect("document_get")
            .is_none(),
        "the refused put stores no row"
    );
    db.shutdown().await;
}

/// A `WITH (crdt=true)` collection refuses a generated column at the
/// `CREATE` with `0A000`, and no collection is created.
#[tokio::test]
async fn a_crdt_collection_refuses_a_generated_column() {
    let (_dir, db) = fresh("gen_crdt").await;
    let error = failure(
        &db,
        "CREATE COLLECTION gen_crdt (id TEXT PRIMARY KEY, price FLOAT, \
         tax FLOAT GENERATED ALWAYS AS (price * 0.1)) WITH (crdt=true)",
    )
    .await;
    assert_eq!(error.code(), ErrorCode::SQL_NOT_ENABLED, "{error}");
    assert_eq!(
        error.message(),
        "field 'tax': GENERATED ALWAYS AS is not supported on a CRDT collection; \
         its state is merged by every replica"
    );
    assert_eq!(stored_fields(&db, "gen_crdt").await, None);
    db.shutdown().await;
}

/// `WITH (crdt=true)` persists `meta.crdt == true` across reopen,
/// `WITH (crdt=false)` and default store `false`, and `WITH (crdt=true, bitemporal=true)`
/// persists both flags.
#[tokio::test]
async fn crdt_flag_persists_across_a_reopen() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("crdt_reopen.db");
    let cases = [
        ("crdt_on", "WITH (crdt=true)", true, false),
        ("crdt_quoted", "WITH (crdt='TRUE')", true, false),
        ("crdt_bi", "WITH (crdt=true, bitemporal=true)", true, true),
        ("crdt_off", "WITH (crdt=false)", false, false),
        ("crdt_default", "", false, false),
    ];

    {
        let db = open(&path).await;
        for (name, suffix, want_crdt, want_bi) in cases {
            exec(
                &db,
                &format!("CREATE COLLECTION {name} (id TEXT PRIMARY KEY, v INT) {suffix}"),
            )
            .await;
            let meta = stored_meta(&db, name).await.expect("collection meta");
            assert_eq!(meta.crdt, want_crdt, "{name} before reopen");
            assert_eq!(meta.bitemporal, want_bi, "{name} bitemporal before reopen");
        }
        db.flush().await.expect("flush");
        db.shutdown().await;
    }

    let db = open(&path).await;
    for (name, _, want_crdt, want_bi) in cases {
        let meta = stored_meta(&db, name).await.expect("reopened meta");
        assert_eq!(meta.crdt, want_crdt, "{name} after reopen");
        assert_eq!(meta.bitemporal, want_bi, "{name} bitemporal after reopen");
    }
    db.shutdown().await;
}

/// `WITH (crdt=true)` skips declared-column coercion on `document_put`,
/// `INSERT ... SELECT`, and computed `UPDATE`.
#[tokio::test]
async fn crdt_collection_skips_declared_column_coercion() {
    let (_dir, db) = fresh("crdt_no_coerce").await;
    exec(
        &db,
        "CREATE COLLECTION crdt_put (id TEXT PRIMARY KEY, d DECIMAL(5,2), n SMALLINT, r REAL) \
         WITH (crdt=true)",
    )
    .await;
    let mut doc = Document::new("a");
    doc.set(
        "d",
        Value::Decimal("1.005".parse().expect("decimal literal")),
    );
    doc.set("n", Value::Integer(40000));
    doc.set("r", Value::Integer(2));
    db.document_put("crdt_put", doc)
        .await
        .expect("document_put");
    let stored = db
        .document_get("crdt_put", "a")
        .await
        .expect("document_get")
        .expect("the row");
    assert_eq!(
        stored.fields.get("d").map(text_of).as_deref(),
        Some("1.005")
    );
    assert_eq!(stored.fields.get("n"), Some(&Value::Integer(40000)));
    assert_eq!(stored.fields.get("r"), Some(&Value::Integer(2)));

    create_v(&db, "crdt_copy_src", "DECIMAL").await;
    exec(&db, "INSERT INTO crdt_copy_src (id, v) VALUES ('a', 1.005)").await;
    exec(
        &db,
        "INSERT INTO crdt_copy_src (id, v) VALUES ('b', 123456.789)",
    )
    .await;
    exec(
        &db,
        "CREATE COLLECTION crdt_copy (id TEXT PRIMARY KEY, v DECIMAL(5,2)) WITH (crdt=true)",
    )
    .await;
    exec(&db, "INSERT INTO crdt_copy SELECT * FROM crdt_copy_src").await;
    assert_eq!(
        text_of(&cell(&db, "SELECT v FROM crdt_copy WHERE id = 'a'").await),
        "1.005"
    );
    assert_eq!(
        text_of(&cell(&db, "SELECT v FROM crdt_copy WHERE id = 'b'").await),
        "123456.789"
    );

    exec(
        &db,
        "CREATE COLLECTION crdt_upd (id TEXT PRIMARY KEY, v SMALLINT) WITH (crdt=true)",
    )
    .await;
    exec(&db, "INSERT INTO crdt_upd (id, v) VALUES ('a', 1)").await;
    exec(&db, "UPDATE crdt_upd SET v = v + 39999 WHERE id = 'a'").await;
    assert_eq!(read_v(&db, "crdt_upd").await, "40000");
    db.shutdown().await;
}

/// `WITH (crdt=true, bitemporal=true)` still refuses `GENERATED ALWAYS AS`
/// with `0A000`, and no collection is created.
#[tokio::test]
async fn a_bitemporal_crdt_collection_refuses_a_generated_column() {
    let (_dir, db) = fresh("gen_crdt_bi").await;
    let error = failure(
        &db,
        "CREATE COLLECTION gen_crdt_bi (id TEXT PRIMARY KEY, price FLOAT, \
         tax FLOAT GENERATED ALWAYS AS (price * 0.1)) WITH (crdt=true, bitemporal=true)",
    )
    .await;
    assert_eq!(error.code(), ErrorCode::SQL_NOT_ENABLED, "{error}");
    assert_eq!(
        error.message(),
        "field 'tax': GENERATED ALWAYS AS is not supported on a CRDT collection; \
         its state is merged by every replica"
    );
    assert_eq!(stored_fields(&db, "gen_crdt_bi").await, None);
    db.shutdown().await;
}

/// Invalid `crdt` option values and `crdt=true` on non-document engines are
/// refused with `BAD_REQUEST`, and no collection is created.
#[tokio::test]
async fn invalid_crdt_option_and_non_document_engines_are_refused() {
    let (_dir, db) = fresh("crdt_refused").await;
    for (name, statement) in [
        (
            "crdt_bad_val",
            "CREATE COLLECTION crdt_bad_val (id TEXT PRIMARY KEY) WITH (crdt=maybe)",
        ),
        (
            "crdt_kv",
            "CREATE COLLECTION crdt_kv (id TEXT PRIMARY KEY, v TEXT) WITH (engine='kv', crdt=true)",
        ),
        (
            "crdt_col",
            "CREATE COLLECTION crdt_col (id TEXT PRIMARY KEY, v INT) WITH (engine='columnar', crdt=true)",
        ),
        (
            "crdt_strict",
            "CREATE COLLECTION crdt_strict (id TEXT PRIMARY KEY, v INT) WITH (engine='strict', crdt=true)",
        ),
        (
            "crdt_table",
            "CREATE TABLE crdt_table (id TEXT PRIMARY KEY, v INT) WITH (crdt=true)",
        ),
    ] {
        let error = failure(&db, statement).await;
        assert_eq!(error.code(), ErrorCode::BAD_REQUEST, "{statement}: {error}");
        assert!(stored_meta(&db, name).await.is_none(), "{statement}");
        assert!(
            db.execute_sql(&format!("SELECT * FROM {name}"), &[])
                .await
                .is_err(),
            "{statement}: collection must not exist"
        );
    }
    db.shutdown().await;
}

/// Zero-row `INSERT ... SELECT` naming a generated column (with explicit or
/// implicit target list, empty source, `WHERE 1 = 0`, or `LIMIT 0`) fails
/// with `428C9` before scanning rows.
#[tokio::test]
async fn zero_row_insert_select_naming_generated_column_is_428c9() {
    let (_dir, db) = fresh("gen_ins_sel_zero").await;
    create_generated(&db, "gen_sel_zero").await;
    exec(
        &db,
        "CREATE COLLECTION gen_sel_empty_src (id TEXT PRIMARY KEY, price FLOAT, tax FLOAT) \
         WITH (engine='document_schemaless')",
    )
    .await;
    exec(
        &db,
        "CREATE COLLECTION gen_sel_full_src (id TEXT PRIMARY KEY, price FLOAT, tax FLOAT) \
         WITH (engine='document_schemaless')",
    )
    .await;
    exec(
        &db,
        "INSERT INTO gen_sel_full_src (id, price, tax) VALUES ('s1', 10, 99)",
    )
    .await;

    for statement in [
        "INSERT INTO gen_sel_zero (id, price, tax) SELECT id, price, tax FROM gen_sel_empty_src",
        "INSERT INTO gen_sel_zero (id, price, tax) SELECT id, price, tax FROM gen_sel_full_src WHERE 1 = 0",
        "INSERT INTO gen_sel_zero (id, price, tax) SELECT id, price, tax FROM gen_sel_full_src LIMIT 0",
        "INSERT INTO gen_sel_zero SELECT id, price, tax FROM gen_sel_empty_src",
    ] {
        assert_refused_generated(&db, statement).await;
    }
    assert!(ids(&db, "gen_sel_zero").await.is_empty());
    db.shutdown().await;
}

/// Zero-match `UPDATE ... FROM` assigning a generated column (empty source,
/// empty target, or disjoint join key) fails with `428C9` and leaves target
/// rows untouched; matching `UPDATE ... FROM` updating a dependency
/// recomputes the generated column.
#[tokio::test]
async fn zero_match_update_from_generated_column_is_428c9_and_dep_recomputes() {
    let (_dir, db) = fresh("gen_upd_from").await;
    create_generated(&db, "gen_uf_target").await;
    create_generated(&db, "gen_uf_empty_target").await;
    exec(
        &db,
        "CREATE COLLECTION gen_uf_empty_src (id TEXT PRIMARY KEY, price FLOAT) \
         WITH (engine='document_schemaless')",
    )
    .await;
    exec(
        &db,
        "CREATE COLLECTION gen_uf_src (id TEXT PRIMARY KEY, price FLOAT) \
         WITH (engine='document_schemaless')",
    )
    .await;

    exec(
        &db,
        "INSERT INTO gen_uf_target (id, price) VALUES ('a', 10)",
    )
    .await;
    exec(&db, "INSERT INTO gen_uf_src (id, price) VALUES ('b', 20)").await;

    for statement in [
        "UPDATE gen_uf_target SET tax = 5 FROM gen_uf_empty_src AS s WHERE gen_uf_target.id = s.id",
        "UPDATE gen_uf_empty_target SET tax = 5 FROM gen_uf_src AS s WHERE gen_uf_empty_target.id = s.id",
        "UPDATE gen_uf_target SET tax = 5 FROM gen_uf_src AS s WHERE gen_uf_target.id = s.id",
    ] {
        assert_refused_generated(&db, statement).await;
    }
    assert!(read_tax(&db, "gen_uf_target", "a").await.starts_with('1'));
    assert!(ids(&db, "gen_uf_empty_target").await.is_empty());

    exec(&db, "INSERT INTO gen_uf_src (id, price) VALUES ('a', 30)").await;
    exec(
        &db,
        "UPDATE gen_uf_target SET price = s.price FROM gen_uf_src AS s WHERE gen_uf_target.id = s.id",
    )
    .await;
    assert!(read_tax(&db, "gen_uf_target", "a").await.starts_with('3'));
    db.shutdown().await;
}

/// Zero-match `MERGE` clauses assigning or inserting a generated column fail
/// with `428C9` across empty sources, unmatched-only sources, matched-only
/// sources, and unsatisfiable clause predicates, leaving target rows untouched.
#[tokio::test]
async fn zero_match_merge_generated_column_is_428c9() {
    let (_dir, db) = fresh("gen_merge_zero").await;
    create_generated(&db, "gen_mg_target").await;
    exec(
        &db,
        "CREATE COLLECTION gen_mg_empty_src (id TEXT PRIMARY KEY, price FLOAT) \
         WITH (engine='document_schemaless')",
    )
    .await;
    exec(
        &db,
        "CREATE COLLECTION gen_mg_unmatched_src (id TEXT PRIMARY KEY, price FLOAT) \
         WITH (engine='document_schemaless')",
    )
    .await;
    exec(
        &db,
        "CREATE COLLECTION gen_mg_matched_src (id TEXT PRIMARY KEY, price FLOAT) \
         WITH (engine='document_schemaless')",
    )
    .await;

    exec(
        &db,
        "INSERT INTO gen_mg_target (id, price) VALUES ('a', 10)",
    )
    .await;
    exec(
        &db,
        "INSERT INTO gen_mg_unmatched_src (id, price) VALUES ('b', 20)",
    )
    .await;
    exec(
        &db,
        "INSERT INTO gen_mg_matched_src (id, price) VALUES ('a', 30)",
    )
    .await;

    for statement in [
        "MERGE INTO gen_mg_target AS t \
         USING (SELECT id, price FROM gen_mg_empty_src) AS s ON t.id = s.id \
         WHEN NOT MATCHED THEN INSERT (id, price, tax) VALUES (s.id, s.price, 1)",
        "MERGE INTO gen_mg_target AS t \
         USING (SELECT id, price FROM gen_mg_empty_src) AS s ON t.id = s.id \
         WHEN MATCHED THEN UPDATE SET tax = 5",
        "MERGE INTO gen_mg_target AS t \
         USING (SELECT id, price FROM gen_mg_unmatched_src) AS s ON t.id = s.id \
         WHEN MATCHED THEN UPDATE SET tax = 5",
        "MERGE INTO gen_mg_target AS t \
         USING (SELECT id, price FROM gen_mg_matched_src) AS s ON t.id = s.id \
         WHEN NOT MATCHED THEN INSERT (id, price, tax) VALUES (s.id, s.price, 1)",
        "MERGE INTO gen_mg_target AS t \
         USING (SELECT id, price FROM gen_mg_matched_src) AS s ON t.id = s.id \
         WHEN MATCHED AND 1 = 0 THEN UPDATE SET tax = 5",
    ] {
        assert_refused_generated(&db, statement).await;
    }
    assert_eq!(ids(&db, "gen_mg_target").await, vec!["a"]);
    assert!(read_tax(&db, "gen_mg_target", "a").await.starts_with('1'));
    db.shutdown().await;
}
