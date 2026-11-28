use std::collections::HashMap;

use nodedb_types::columnar::{ColumnDef, ColumnType, ColumnarProfile};

use super::*;
use crate::engine::fts::ordinal_admission::OrdinalAdmission;
use crate::query::engine::test_engine;

async fn seed(engine: &LiteQueryEngine<crate::PagedbStorageMem>) {
    let schema = ColumnarSchema::new(vec![
        ColumnDef::required("sku", ColumnType::String).with_primary_key(),
        ColumnDef::nullable("qty", ColumnType::Int64),
    ])
    .expect("schema");
    engine
        .columnar
        .create_collection("items", schema, ColumnarProfile::Plain, false)
        .await
        .expect("create");
}

fn payload(sku: &str, qty: i64) -> Vec<u8> {
    let mut row = HashMap::new();
    row.insert("sku".to_string(), Value::String(sku.into()));
    row.insert("qty".to_string(), Value::Integer(qty));
    zerompk::to_msgpack_vec(&Value::Object(row)).expect("encode")
}

async fn run(
    engine: &LiteQueryEngine<crate::PagedbStorageMem>,
    intent: ColumnarInsertIntent,
    bytes: &[u8],
) -> Result<u64, LiteError> {
    insert(
        engine,
        None,
        "items",
        InsertParams {
            payload: bytes,
            format: "msgpack",
            intent,
            on_conflict_updates: &[],
            surrogates: &[],
            schema_bytes: &[],
            system_from: SystemStamp::Fresh(OrdinalAdmission::for_tests()),
            restored_versions: &[],
        },
    )
    .await
    .map(|(r, _)| r.rows_affected)
}

/// Only Origin's backup restore emits a RESTORE re-issue. Lite refuses
/// it with a typed error and writes nothing.
#[tokio::test]
async fn restore_intent_is_refused() {
    let engine = test_engine().await;
    seed(&engine).await;
    let err = run(&engine, ColumnarInsertIntent::Restore, &payload("a", 1))
        .await
        .expect_err("restore");
    assert!(matches!(err, LiteError::Unsupported { .. }), "{err}");
    assert!(
        engine
            .columnar
            .list_rows("items")
            .await
            .expect("rows")
            .is_empty()
    );
}

fn filter_sku(sku: &str) -> Vec<u8> {
    let filter = ScanFilter {
        field: "sku".into(),
        op: nodedb_query::scan_filter::FilterOp::Eq,
        value: Value::String(sku.into()),
        clauses: Vec::new(),
        expr: None,
    };
    zerompk::to_msgpack_vec(&vec![filter]).expect("encode filter")
}

/// An update ends the old version at its stamp and a delete ends the
/// current one. Each stays readable at a cut before its end.
#[tokio::test]
async fn update_and_delete_keep_versions_at_their_stamps() {
    use nodedb_columnar::VersionCut;

    let engine = test_engine().await;
    seed(&engine).await;
    insert(
        &engine,
        None,
        "items",
        InsertParams {
            payload: &payload("a", 1),
            format: "msgpack",
            intent: ColumnarInsertIntent::Insert,
            on_conflict_updates: &[],
            surrogates: &[],
            schema_bytes: &[],
            system_from: SystemStamp::At(100),
            restored_versions: &[],
        },
    )
    .await
    .expect("insert");
    let set_qty = vec![(
        "qty".to_string(),
        UpdateValue::Literal(nodedb_types::value_to_msgpack(&Value::Integer(2)).expect("v")),
    )];
    let updated = update(
        &engine,
        None,
        "items",
        &filter_sku("a"),
        &set_qty,
        SystemStamp::At(200),
    )
    .await
    .expect("update");
    assert_eq!(updated.rows_affected, 1);
    let guard = engine.fts_state.admit_mutation().await.expect("admit");
    let deleted = delete(
        &engine,
        guard.permit(),
        "items",
        &filter_sku("a"),
        SystemStamp::At(300),
    )
    .await
    .expect("delete");
    assert_eq!(deleted.rows_affected, 1);
    drop(guard);

    let qty_at = |cut| {
        let engine = &engine;
        async move {
            engine
                .columnar
                .scan_versions("items", cut)
                .await
                .expect("scan")
                .into_iter()
                .map(|row| (row.sys_from, row.values[1].clone()))
                .collect::<Vec<_>>()
        }
    };
    assert_eq!(
        qty_at(VersionCut::At(150)).await,
        vec![(100, Value::Integer(1))]
    );
    assert_eq!(
        qty_at(VersionCut::At(250)).await,
        vec![(200, Value::Integer(2))]
    );
    assert!(
        qty_at(VersionCut::At(300)).await.is_empty(),
        "deleted at 300"
    );
    assert!(qty_at(VersionCut::Current).await.is_empty());
    let mut all = qty_at(VersionCut::All).await;
    all.sort_by_key(|(from, _)| *from);
    assert_eq!(
        all,
        vec![(100, Value::Integer(1)), (200, Value::Integer(2))],
        "both versions stay as history"
    );
}

#[tokio::test]
async fn insert_unique_duplicate_pk_is_a_unique_violation() {
    let engine = test_engine().await;
    seed(&engine).await;
    let first = run(
        &engine,
        ColumnarInsertIntent::InsertUnique,
        &payload("a", 1),
    )
    .await
    .expect("first insert");
    assert_eq!(first, 1);
    let err = run(
        &engine,
        ColumnarInsertIntent::InsertUnique,
        &payload("a", 2),
    )
    .await
    .expect_err("duplicate");
    assert!(matches!(err, LiteError::UniqueViolation { .. }), "{err}");
    let rows = engine.columnar.list_rows("items").await.expect("rows");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0][1], Value::Integer(1), "the first row is kept");
}

#[tokio::test]
async fn insert_if_absent_duplicate_pk_is_skipped() {
    let engine = test_engine().await;
    seed(&engine).await;
    run(&engine, ColumnarInsertIntent::Insert, &payload("a", 1))
        .await
        .expect("first insert");
    let n = run(
        &engine,
        ColumnarInsertIntent::InsertIfAbsent,
        &payload("a", 2),
    )
    .await
    .expect("if absent");
    assert_eq!(n, 0);
}
