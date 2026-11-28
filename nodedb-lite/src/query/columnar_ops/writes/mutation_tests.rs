use std::collections::HashMap;

use nodedb_types::columnar::{ColumnDef, ColumnType, ColumnarProfile};

use super::*;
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
    let guard = engine.fts_state.admit_mutation().await?;
    let result = insert(
        engine,
        guard.permit(),
        "items",
        InsertParams {
            payload: bytes,
            format: "msgpack",
            intent,
            on_conflict_updates: &[],
            surrogates: &[],
            schema_bytes: &[],
            system_from: SystemStamp::Fresh(guard.permit().ordinal_admission()),
            restored_versions: &[],
        },
    )
    .await
    .map(|(r, _)| r.rows_affected);
    guard.finish(result)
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
    let guard = engine.fts_state.admit_mutation().await.expect("admit");
    insert(
        &engine,
        guard.permit(),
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
        guard.permit(),
        "items",
        &filter_sku("a"),
        &set_qty,
        SystemStamp::At(200),
    )
    .await
    .expect("update");
    assert_eq!(updated.rows_affected, 1);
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

/// A physical PUT of a row adds its R-tree entry and vector node, and a
/// PUT that replaces the row moves both in the row's batch.
#[tokio::test]
async fn a_put_moves_the_rows_r_tree_entry_and_vector_node() {
    use crate::engine::vector::VectorIndexKey;
    use nodedb_types::BoundingBox;

    let engine = test_engine().await;
    let schema = ColumnarSchema::new(vec![
        ColumnDef::required("id", ColumnType::Int64).with_primary_key(),
        ColumnDef::nullable("loc", ColumnType::Geometry),
        ColumnDef::nullable("emb", ColumnType::Vector(2)),
    ])
    .expect("schema");
    engine
        .columnar
        .create_collection("spots", schema, ColumnarProfile::Plain, false)
        .await
        .expect("create");
    let put = |x: f64, y: f64, emb: [f64; 2]| {
        let mut row = HashMap::new();
        row.insert("id".to_string(), Value::Integer(1));
        row.insert(
            "loc".to_string(),
            Value::String(format!(
                "{{\"type\":\"Point\",\"coordinates\":[{x:.1},{y:.1}]}}"
            )),
        );
        row.insert(
            "emb".to_string(),
            Value::Array(emb.iter().map(|v| Value::Float(*v)).collect()),
        );
        zerompk::to_msgpack_vec(&Value::Object(row)).expect("encode")
    };
    let write = |bytes: Vec<u8>| {
        let engine = &engine;
        async move {
            let guard = engine.fts_state.admit_mutation().await.expect("admit");
            let result = insert(
                engine,
                guard.permit(),
                "spots",
                InsertParams {
                    payload: &bytes,
                    format: "msgpack",
                    intent: ColumnarInsertIntent::Put,
                    on_conflict_updates: &[],
                    surrogates: &[],
                    schema_bytes: &[],
                    system_from: SystemStamp::Fresh(guard.permit().ordinal_admission()),
                    restored_versions: &[],
                },
            )
            .await;
            guard.finish(result).expect("put");
        }
    };
    let spatial_hits = |x: f64, y: f64| {
        let spatial = engine.spatial.lock().expect("spatial lock");
        let bbox = BoundingBox::new(x - 1.0, y - 1.0, x + 1.0, y + 1.0);
        spatial
            .search("spots", "loc", &bbox)
            .into_iter()
            .filter_map(|entry| spatial.doc_id_for_entry(entry.id).map(str::to_string))
            .collect::<Vec<_>>()
    };
    let nearest = |query: [f32; 2]| {
        let key = VectorIndexKey::new("spots", "emb");
        let indices = engine.vector_state.hnsw_indices.lock().expect("hnsw lock");
        let ids = engine
            .vector_state
            .vector_id_map
            .lock()
            .expect("id map lock");
        indices
            .get(&key)
            .map(|index| {
                index
                    .search(&query, 10, 64)
                    .expect("search")
                    .into_iter()
                    .filter_map(|hit| {
                        ids.doc_id(&key, hit.id)
                            .map(|id| (id.to_owned(), hit.distance))
                    })
                    .collect::<Vec<_>>()
            })
            .unwrap_or_default()
    };
    let id = engine
        .columnar
        .storage_id_for_key("spots", &[Value::Integer(1)])
        .expect("storage id");

    write(put(10.0, 20.0, [1.0, 0.0])).await;
    assert_eq!(spatial_hits(10.0, 20.0), vec![id.clone()]);
    let hits = nearest([1.0, 0.0]);
    assert_eq!(hits.len(), 1);
    assert_eq!(hits[0].0, id);
    assert!(hits[0].1 < 1e-4, "{hits:?}");

    write(put(50.0, 60.0, [0.0, 1.0])).await;
    assert!(spatial_hits(10.0, 20.0).is_empty(), "the old entry is gone");
    assert_eq!(spatial_hits(50.0, 60.0), vec![id.clone()]);
    let hits = nearest([0.0, 1.0]);
    assert_eq!(hits.len(), 1, "the old node is gone: {hits:?}");
    assert_eq!(hits[0].0, id);
    assert!(hits[0].1 < 1e-4, "{hits:?}");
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
