// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::engine::document::history::key::coll_prefix;
use loro::{Container, ContainerID, ContainerTrait, LoroDoc, ValueOrContainer};

fn snapshot<S: StorageEngine>(engine: &LiteQueryEngine<S>) -> LoroDoc {
    let doc = LoroDoc::new();
    doc.import(
        &engine
            .crdt
            .lock()
            .expect("crdt")
            .export_snapshot("docs")
            .expect("snapshot"),
    )
    .expect("snapshot import");
    doc
}

fn identities(doc: &LoroDoc) -> Vec<ContainerID> {
    let Some(ValueOrContainer::Container(Container::Map(row))) = doc.get_map("docs").get("d1")
    else {
        panic!("native parent");
    };
    let mut ids = vec![row.id()];
    for field in ["metadata", "tags", "body"] {
        let Some(ValueOrContainer::Container(child)) = row.get(field) else {
            panic!("native child {field}");
        };
        ids.push(child.id());
    }
    ids
}

pub(super) fn attach_blocks<S: StorageEngine>(engine: &LiteQueryEngine<S>) {
    engine
        .crdt
        .lock()
        .expect("crdt")
        .list_insert(
            "docs",
            "d1",
            "blocks",
            0,
            &HashMap::from([("t".to_string(), Value::String("block".into()))]),
        )
        .expect("list insert");
}

#[tokio::test]
async fn discarded_native_candidates_preserve_ids_content_history_and_delayed_edits() {
    for route in [Route::Direct, Route::Physical] {
        for fields in [
            Some((r#"{"v":"changed"}"#, false)),
            Some((r#"{"v":"changed"}"#, true)),
            None,
        ] {
            for fault in [1, 4] {
                let (db, mode) = empty_fault_db().await;
                let engine = &db.query_engine;
                let expected = super::projection::seed_native(engine);
                write(engine, route, "d1", Some((r#"{"v":"original"}"#, true)))
                    .await
                    .expect("native initial commit");
                let original = engine
                    .crdt
                    .lock()
                    .expect("crdt")
                    .read_document("docs", "d1");
                assert_eq!(
                    original
                        .as_ref()
                        .map(|row| loro_value_to_value(row).expect("typed row")),
                    Some(Value::Object(expected))
                );
                let source = snapshot(engine);
                let ids = identities(&source);
                let frontier = source.oplog_vv();
                let history = versions(engine).await;
                let pending = db.pending_crdt_deltas().expect("pending");
                let pending: Vec<_> = pending
                    .into_iter()
                    .map(|delta| (delta.mutation_id, delta.delta_bytes))
                    .collect();
                let batches = mode.batches();

                let delayed = snapshot(engine);
                delayed.set_peer_id(765).expect("remote peer");
                let start = delayed.oplog_vv();
                let Some(ValueOrContainer::Container(Container::Map(row))) =
                    delayed.get_map("docs").get("d1")
                else {
                    panic!("row")
                };
                let Some(ValueOrContainer::Container(Container::Map(metadata))) =
                    row.get("metadata")
                else {
                    panic!("metadata")
                };
                metadata
                    .insert("late", "peer edit")
                    .expect("remote map edit");
                let Some(ValueOrContainer::Container(Container::List(tags))) = row.get("tags")
                else {
                    panic!("tags")
                };
                tags.insert(2, "remote").expect("remote list edit");
                let Some(ValueOrContainer::Container(Container::Text(body))) = row.get("body")
                else {
                    panic!("body")
                };
                body.insert(0, "delayed ").expect("remote text edit");
                delayed.commit();
                let delta = delayed
                    .export(loro::ExportMode::updates(&start))
                    .expect("remote delta");

                mode.store(fault, Ordering::SeqCst);
                let mut candidate = Box::pin(write(engine, route, "d1", fields));
                if fault == 1 {
                    assert!(matches!(
                        candidate.await.expect_err("storage error"),
                        LiteError::Storage { .. }
                    ));
                } else {
                    tokio::select! {
                        _ = mode.entered() => {}
                        result = &mut candidate => panic!("candidate completed before receipt pause: {result:?}"),
                    }
                    drop(candidate);
                    assert_eq!(mode.batches(), batches);
                }
                mode.store(0, Ordering::SeqCst);
                assert_eq!(versions(engine).await, history);
                assert_eq!(
                    engine
                        .crdt
                        .lock()
                        .expect("crdt")
                        .read_document("docs", "d1"),
                    original
                );
                assert_eq!(identities(&snapshot(engine)), ids);
                assert_eq!(snapshot(engine).oplog_vv(), frontier);
                assert_eq!(
                    db.pending_crdt_deltas()
                        .expect("pending")
                        .into_iter()
                        .map(|delta| (delta.mutation_id, delta.delta_bytes))
                        .collect::<Vec<_>>(),
                    pending
                );
                engine
                    .crdt
                    .lock()
                    .expect("crdt")
                    .import_remote("docs", &delta)
                    .expect("delayed import");
                assert_eq!(
                    engine
                        .crdt
                        .lock()
                        .expect("crdt")
                        .read_document("docs", "d1"),
                    Some(row.get_deep_value())
                );
                assert_eq!(identities(&snapshot(engine)), ids);
                db.shutdown().await;
            }
        }
    }
}

#[tokio::test]
async fn scalar_json_arrays_and_maps_keep_complete_temporal_versions() {
    for route in [Route::Direct, Route::Physical] {
        let engine = crate::query::engine::test_engine().await;
        engine
            .execute_sql("CREATE COLLECTION docs WITH (crdt=true, bitemporal=true)")
            .await
            .expect("collection");
        write(
            &engine,
            route,
            "d1",
            Some((
                r#"{"arr":[1,{"deep":"kept"}],"obj":{"nested":[true,2]}}"#,
                false,
            )),
        )
        .await
        .expect("structured insert");
        write(&engine, route, "d1", Some((r#"{"v":"changed"}"#, true)))
            .await
            .expect("structured merge");
        let native = snapshot(&engine);
        let Some(ValueOrContainer::Container(Container::Map(row))) =
            native.get_map("docs").get("d1")
        else {
            panic!("native parent");
        };
        assert!(matches!(
            row.get("arr"),
            Some(ValueOrContainer::Value(LoroValue::List(_)))
        ));
        assert!(matches!(
            row.get("obj"),
            Some(ValueOrContainer::Value(LoroValue::Map(_)))
        ));
        let result = engine
            .execute_sql("SELECT arr, obj FROM docs AS OF SYSTEM TIME NULL")
            .await
            .expect("structured history");
        let expected = vec![
            Value::Array(vec![
                Value::Integer(1),
                Value::Object(std::collections::HashMap::from([(
                    "deep".into(),
                    Value::String("kept".into()),
                )])),
            ]),
            Value::Object(std::collections::HashMap::from([(
                "nested".into(),
                Value::Array(vec![Value::Bool(true), Value::Integer(2)]),
            )])),
        ];
        assert_eq!(result.rows, vec![expected.clone(), expected]);
    }
}

#[tokio::test]
async fn mixed_candidate_validation_preserves_every_authoritative_row() {
    let (db, _) = fault_db().await;
    let engine = &db.query_engine;
    write(
        engine,
        Route::Direct,
        "scalar",
        Some((r#"{"v":"before"}"#, false)),
    )
    .await
    .expect("scalar");
    attach_blocks(engine);
    let before = engine.crdt.lock().expect("crdt").read("docs", "scalar");
    let nested = engine.crdt.lock().expect("crdt").read("docs", "d1");
    let pending = engine.crdt.lock().expect("crdt").pending_deltas().len();
    let history = engine
        .storage
        .scan_prefix(Namespace::DocumentHistory, &coll_prefix("docs"))
        .await
        .expect("history");
    assert!(
        !history.is_empty(),
        "the baseline contains committed history"
    );
    let guard = engine.fts_state.admit_mutation().await.unwrap();
    let mut write = HistoryWrite::begin(engine, guard.permit(), "docs")
        .await
        .expect("history unit");
    let fields = [("v", LoroValue::String("after".into()))];
    let invalid = [("blocks", LoroValue::String("scalar".into()))];
    {
        let mut crdt = engine.crdt.lock().expect("crdt");
        let error = write
            .apply(
                &mut crdt,
                "docs",
                &[
                    ("scalar", CrdtUnitWrite::SetFields(&fields)),
                    ("d1", CrdtUnitWrite::SetFields(&invalid)),
                ],
            )
            .expect_err("native container assignment");
        assert!(matches!(error, LiteError::TypeMismatch { .. }), "{error}");
        assert_eq!(crdt.read("docs", "scalar"), before);
        assert_eq!(crdt.read("docs", "d1"), nested);
        assert_eq!(crdt.pending_deltas().len(), pending);
    }
    drop(write);
    drop(guard);
    assert_eq!(
        engine
            .storage
            .scan_prefix(Namespace::DocumentHistory, &coll_prefix("docs"))
            .await
            .expect("history"),
        history
    );
    assert_restored(&db);
    db.shutdown().await;
}
