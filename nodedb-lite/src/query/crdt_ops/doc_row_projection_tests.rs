// SPDX-License-Identifier: Apache-2.0

use super::*;
use nodedb_physical::physical_plan::document::ReturningItem;

async fn named<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    route: Route,
    fields: Option<&str>,
) -> QueryResult {
    let spec = ReturningSpec {
        columns: ReturningColumns::Named(vec![
            ReturningItem::Column {
                name: "id".into(),
                alias: Some("row_key".into()),
            },
            ReturningItem::Column {
                name: "absent".into(),
                alias: Some("missing".into()),
            },
        ]),
        precommit: None,
    };
    match route {
        Route::Direct => match fields {
            Some(fields) => handle_doc_upsert(
                engine,
                "docs",
                "d1",
                &json_fields(fields),
                true,
                CrdtWriteVerb::Update,
                Some(&spec),
            )
            .await
            .expect("named upsert"),
            None => handle_doc_delete(engine, "docs", "d1", Some(&spec))
                .await
                .expect("named delete"),
        },
        Route::Physical => {
            let op = match fields {
                Some(fields) => CrdtOp::DocUpsert {
                    collection: QualifiedCollection::new(DatabaseId::DEFAULT, "docs"),
                    document_id: "d1".into(),
                    fields: fields_body(fields),
                    surrogate: Surrogate(1),
                    partial: true,
                    verb: CrdtWriteVerb::Update,
                    valid_time: Default::default(),
                    returning: Some(spec),
                    rls_filters: Vec::new(),
                },
                None => CrdtOp::DocDelete {
                    collection: QualifiedCollection::new(DatabaseId::DEFAULT, "docs"),
                    document_id: "d1".into(),
                    surrogate: Some(Surrogate(1)),
                    returning: Some(spec),
                    rls_filters: Vec::new(),
                },
            };
            LiteDataPlaneVisitor::new(engine)
                .crdt(&op)
                .expect("dispatch")
                .await
                .expect("named projection")
        }
    }
}

#[tokio::test]
async fn row_returning_sorts_names_and_preserves_one_stored_typed_id() {
    for route in [Route::Direct, Route::Physical] {
        let engine = crate::query::engine::test_engine().await;
        engine
            .execute_sql("CREATE COLLECTION docs WITH (crdt=true, bitemporal=true)")
            .await
            .expect("collection");
        let stored = write(
            &engine,
            route,
            "d1",
            Some((r#"{"z":"last","id":42,"a":"first"}"#, false)),
        )
        .await
        .expect("stored id");
        assert_eq!(stored.columns, ["a", "id", "z"]);
        assert_eq!(
            stored.rows,
            vec![vec![
                Value::String("first".into()),
                Value::Integer(42),
                Value::String("last".into())
            ]]
        );
        let projected = named(&engine, route, Some(r#"{"z":"changed"}"#)).await;
        assert_eq!(projected.columns, ["row_key", "missing"]);
        assert_eq!(projected.rows, vec![vec![Value::Integer(42), Value::Null]]);
        let deleted = named(&engine, route, None).await;
        assert_eq!(deleted.columns, projected.columns);
        assert_eq!(deleted.rows, projected.rows);
        assert_eq!(deleted.rows_affected, 1);
        let missing = named(&engine, route, None).await;
        assert_eq!(missing.columns, ["row_key", "missing"]);
        assert!(missing.rows.is_empty());
        assert_eq!(missing.rows_affected, 0);
        assert_eq!(missing.command.as_deref(), Some("DELETE"));
    }
}

#[tokio::test]
async fn row_returning_uses_the_document_key_only_when_no_id_field_exists() {
    for route in [Route::Direct, Route::Physical] {
        let engine = crate::query::engine::test_engine().await;
        engine
            .execute_sql("CREATE COLLECTION docs WITH (crdt=true, bitemporal=true)")
            .await
            .expect("collection");
        let inserted = write(&engine, route, "d1", Some((r#"{"a":"first"}"#, false)))
            .await
            .expect("insert");
        assert_eq!(inserted.columns, ["a", "id"]);
        assert_eq!(
            inserted.rows,
            vec![vec![
                Value::String("first".into()),
                Value::String("d1".into())
            ]]
        );
        let projected = named(&engine, route, Some(r#"{"v":"changed"}"#)).await;
        assert_eq!(
            projected.rows,
            vec![vec![Value::String("d1".into()), Value::Null]]
        );
        let deleted = write(&engine, route, "d1", None).await.expect("delete");
        assert_eq!(deleted.columns, ["a", "id", "v"]);
        let missing = write(&engine, route, "d1", None)
            .await
            .expect("missing delete");
        assert!(missing.columns.is_empty());
        assert!(missing.rows.is_empty());
        assert_eq!(missing.rows_affected, 0);
    }
}

pub(super) fn seed_native<S: StorageEngine>(engine: &LiteQueryEngine<S>) -> HashMap<String, Value> {
    let doc = loro::LoroDoc::new();
    let row = doc
        .get_map("docs")
        .insert_container("d1", loro::LoroMap::new())
        .expect("row");
    row.insert("id", 42_i64).expect("id");
    row.insert("v", "original").expect("scalar");
    let metadata = row
        .insert_container("metadata", loro::LoroMap::new())
        .expect("metadata");
    metadata.insert("integer", i64::MAX).expect("integer");
    metadata
        .insert(
            "binary",
            crate::nodedb::convert::value_to_loro(&Value::Bytes(vec![0, 128, 255]))
                .expect("tagged bytes"),
        )
        .expect("binary");
    metadata
        .insert("hidden", "nestedonlyterm")
        .expect("nested text");
    let tags = row
        .insert_container("tags", loro::LoroList::new())
        .expect("tags");
    tags.insert(0, "first").expect("tag");
    tags.insert(1, true).expect("flag");
    let body = row
        .insert_container("body", loro::LoroText::new())
        .expect("body");
    body.insert(0, "native searchabletext").expect("text");
    doc.commit();
    let snapshot = doc.export(loro::ExportMode::Snapshot).expect("snapshot");
    let _admission = engine
        .crdt
        .lock()
        .expect("crdt")
        .import_snapshot("docs", &snapshot)
        .expect("import");
    HashMap::from([
        ("id".into(), Value::Integer(42)),
        ("v".into(), Value::String("original".into())),
        (
            "metadata".into(),
            Value::Object(HashMap::from([
                ("integer".into(), Value::Integer(i64::MAX)),
                ("binary".into(), Value::Bytes(vec![0, 128, 255])),
                ("hidden".into(), Value::String("nestedonlyterm".into())),
            ])),
        ),
        (
            "tags".into(),
            Value::Array(vec![Value::String("first".into()), Value::Bool(true)]),
        ),
        ("body".into(), Value::String("native searchabletext".into())),
    ])
}

#[tokio::test]
async fn live_container_projections_materialize_native_maps_lists_and_text() {
    for route in [Route::Direct, Route::Physical] {
        for partial in [false, true] {
            for temporal in [false, true] {
                let engine = crate::query::engine::test_engine().await;
                engine
                    .execute_sql(if temporal {
                        "CREATE COLLECTION docs WITH (crdt=true, bitemporal=true)"
                    } else {
                        "CREATE COLLECTION docs WITH (crdt=true)"
                    })
                    .await
                    .expect("collection");
                let mut expected = seed_native(&engine);
                expected.insert("v".into(), Value::String("changed".into()));
                let star = write(
                    &engine,
                    route,
                    "d1",
                    Some((r#"{"v":"changed","id":42}"#, partial)),
                )
                .await
                .expect("native star projection");
                assert_eq!(star.columns, ["body", "id", "metadata", "tags", "v"]);
                assert_eq!(
                    star.rows,
                    vec![
                        star.columns
                            .iter()
                            .map(|name| expected[name].clone())
                            .collect::<Vec<_>>()
                    ]
                );
                let named = ReturningSpec {
                    columns: ReturningColumns::Named(vec![
                        ReturningItem::Column {
                            name: "metadata".into(),
                            alias: Some("meta".into()),
                        },
                        ReturningItem::Column {
                            name: "tags".into(),
                            alias: Some("list".into()),
                        },
                        ReturningItem::Column {
                            name: "body".into(),
                            alias: Some("text".into()),
                        },
                        ReturningItem::Column {
                            name: "absent".into(),
                            alias: Some("missing".into()),
                        },
                        ReturningItem::Column {
                            name: "id".into(),
                            alias: Some("row_key".into()),
                        },
                    ]),
                    precommit: None,
                };
                let result = write_projected(
                    &engine,
                    route,
                    "d1",
                    Some((r#"{"v":"changed","id":42}"#, partial)),
                    Some(&named),
                )
                .await
                .expect("named native projection");
                assert_eq!(
                    result.columns,
                    ["meta", "list", "text", "missing", "row_key"]
                );
                assert_eq!(
                    result.rows,
                    vec![vec![
                        expected["metadata"].clone(),
                        expected["tags"].clone(),
                        expected["body"].clone(),
                        Value::Null,
                        Value::Integer(42)
                    ]]
                );
                let materialized = engine
                    .crdt
                    .lock()
                    .expect("crdt")
                    .read_document("docs", "d1")
                    .expect("document");
                assert_eq!(
                    loro_value_to_value(&materialized).expect("typed row"),
                    Value::Object(expected.clone())
                );
                let history = versions(&engine).await;
                assert_eq!(history.len(), if temporal { 2 } else { 0 });
                if temporal {
                    let historical = engine
                        .execute_sql("SELECT metadata, tags, body FROM docs AS OF SYSTEM TIME NULL")
                        .await
                        .expect("native history");
                    let values = vec![
                        expected["metadata"].clone(),
                        expected["tags"].clone(),
                        expected["body"].clone(),
                    ];
                    assert_eq!(historical.rows, vec![values.clone(), values]);
                }
                let deleted = write_projected(&engine, route, "d1", None, Some(&named))
                    .await
                    .expect("native delete");
                assert_eq!(deleted.columns, result.columns);
                assert_eq!(deleted.rows, result.rows);
                assert_eq!(deleted.rows_affected, 1);
                assert!(!engine.crdt.lock().expect("crdt").exists("docs", "d1"));
                let missing = write_projected(&engine, route, "d1", None, Some(&named))
                    .await
                    .expect("missing delete");
                assert_eq!(missing.columns, result.columns);
                assert_eq!(missing.rows_affected, 0);
                assert!(missing.rows.is_empty());
                let history = versions(&engine).await;
                assert_eq!(history.len(), if temporal { 3 } else { 0 });
                if temporal {
                    assert_eq!(history[2].1, VersionTag::Tombstone);
                }
            }
        }
    }
}
