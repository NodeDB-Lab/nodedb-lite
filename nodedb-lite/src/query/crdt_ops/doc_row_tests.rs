// SPDX-License-Identifier: Apache-2.0

use std::collections::HashSet;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use nodedb_client::NodeDb;
use nodedb_physical::PhysicalTaskVisitor;
use nodedb_physical::physical_plan::CrdtOp;
use nodedb_types::{DatabaseId, Namespace, QualifiedCollection, Surrogate};

use super::*;
use crate::engine::document::history::key::{doc_prefix, parse_sys_from};
use crate::engine::document::history::value::{VersionTag, decode_value};
use crate::engine::fts::manager::CutScope;
use crate::query::physical_visitor::LiteDataPlaneVisitor;
use crate::storage::engine::KvPair;
use crate::{LiteConfig, NodeDbLite, PagedbStorageMem};

use crate::query::test_storage::{HistoryFaultControl, HistoryFaultStorage};

#[derive(Clone, Copy, Debug)]
enum Route {
    Direct,
    Physical,
}

/// The typed fields the JSON object `json` spells.
fn json_fields(json: &str) -> HashMap<String, Value> {
    let parsed: serde_json::Value = sonic_rs::from_str(json).expect("fields JSON");
    match Value::from(parsed) {
        Value::Object(fields) => fields,
        other => panic!("fields JSON is a {}, not an object", other.type_name()),
    }
}

/// The CRDT fields body a write of the JSON object `json` carries.
fn fields_body(json: &str) -> Vec<u8> {
    nodedb_physical::physical_plan::encode_fields_body(&json_fields(json)).expect("fields body")
}

async fn write<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    route: Route,
    id: &str,
    fields: Option<(&str, bool)>,
) -> Result<QueryResult, LiteError> {
    let returning = ReturningSpec {
        columns: ReturningColumns::Star,
        precommit: None,
    };
    write_projected(engine, route, id, fields, Some(&returning)).await
}

async fn write_projected<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    route: Route,
    id: &str,
    fields: Option<(&str, bool)>,
    returning: Option<&ReturningSpec>,
) -> Result<QueryResult, LiteError> {
    if matches!(route, Route::Direct) {
        return match fields {
            Some((fields, partial)) => {
                handle_doc_upsert(
                    engine,
                    "docs",
                    id,
                    &json_fields(fields),
                    partial,
                    CrdtWriteVerb::Update,
                    returning,
                )
                .await
            }
            None => handle_doc_delete(engine, "docs", id, returning).await,
        };
    }
    let op = match fields {
        Some((fields, partial)) => CrdtOp::DocUpsert {
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, "docs"),
            document_id: id.into(),
            fields: fields_body(fields),
            surrogate: Surrogate(1),
            partial,
            verb: CrdtWriteVerb::Update,
            valid_time: Default::default(),
            returning: returning.cloned(),
            rls_filters: Vec::new(),
        },
        None => CrdtOp::DocDelete {
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, "docs"),
            document_id: id.into(),
            surrogate: Some(Surrogate(1)),
            returning: returning.cloned(),
            rls_filters: Vec::new(),
        },
    };
    LiteDataPlaneVisitor::new(engine).crdt(&op)?.await
}

async fn versions<S: StorageEngine>(engine: &LiteQueryEngine<S>) -> Vec<(i64, VersionTag)> {
    engine
        .storage
        .scan_prefix(Namespace::DocumentHistory, &doc_prefix("docs", "d1"))
        .await
        .expect("history scan")
        .into_iter()
        .map(|(key, body)| {
            (
                parse_sys_from(&key).expect("ordinal"),
                decode_value(&body).expect("version").tag,
            )
        })
        .collect()
}

fn assert_text<S: StorageEngine>(engine: &LiteQueryEngine<S>, at: i64, term: &str, found: bool) {
    let allowed = HashSet::from(["d1".to_string()]);
    let params = nodedb_types::text_search::TextSearchParams::default();
    let hits = engine
        .fts_state
        .manager
        .lock()
        .expect("text manager")
        .search_at(
            "docs",
            "",
            term,
            10,
            CutScope {
                params: &params,
                allowed: Some(&allowed),
                at,
            },
        )
        .expect("text search");
    assert_eq!(!hits.is_empty(), found, "{term} at {at}");
}

#[tokio::test]
async fn row_routes_keep_replacement_merge_and_delete_history_at_text_ordinals() {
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
            Some((r#"{"v":"alpha","kept":"retained"}"#, false)),
        )
        .await
        .expect("insert");
        let merged = write(&engine, route, "d1", Some((r#"{"v":"bravo"}"#, true)))
            .await
            .expect("merge");
        assert_eq!(merged.command.as_deref(), Some("UPDATE"));
        assert_eq!(merged.columns, ["id", "kept", "v"]);
        assert_eq!(
            merged.rows,
            vec![vec![
                Value::String("d1".into()),
                Value::String("retained".into()),
                Value::String("bravo".into())
            ]]
        );
        assert_eq!(
            engine
                .crdt
                .lock()
                .expect("crdt")
                .read_field("docs", "d1", "kept"),
            Some(LoroValue::String("retained".into()))
        );
        let replaced = write(&engine, route, "d1", Some((r#"{"v":"charlie"}"#, false)))
            .await
            .expect("replacement");
        assert_eq!(replaced.columns, ["id", "v"]);
        assert_eq!(
            replaced.rows,
            vec![vec![
                Value::String("d1".into()),
                Value::String("charlie".into())
            ]]
        );
        assert_eq!(
            engine
                .crdt
                .lock()
                .expect("crdt")
                .read_field("docs", "d1", "kept"),
            None
        );
        let deleted = write(&engine, route, "d1", None).await.expect("delete");
        assert_eq!(deleted.command.as_deref(), Some("DELETE"));
        assert_eq!(deleted.rows_affected, 1);
        assert_eq!(deleted.columns, replaced.columns);
        assert_eq!(deleted.rows, replaced.rows);
        let history = versions(&engine).await;
        assert_eq!(history.len(), 4);
        assert_eq!(history[3].1, VersionTag::Tombstone);
        for (index, term) in ["alpha", "bravo", "charlie"].into_iter().enumerate() {
            assert_text(&engine, history[index].0 - 1, term, false);
            assert_text(&engine, history[index].0, term, true);
            assert_text(&engine, history[index + 1].0, term, false);
        }
        let absent = write(&engine, route, "d1", None)
            .await
            .expect("absent delete");
        assert_eq!(absent.rows_affected, 0);
        assert_eq!(absent.command.as_deref(), Some("DELETE"));
        assert!(absent.columns.is_empty());
        assert!(absent.rows.is_empty());
        assert_eq!(versions(&engine).await, history);
        assert!(
            engine
                .execute_sql("SELECT id FROM docs")
                .await
                .expect("current")
                .rows
                .is_empty()
        );
        let all = engine
            .execute_sql("SELECT v FROM docs AS OF SYSTEM TIME NULL")
            .await
            .expect("all versions");
        assert_eq!(
            all.rows,
            ["alpha", "bravo", "charlie", "charlie"].map(|value| vec![Value::String(value.into())])
        );
    }
}

#[tokio::test]
async fn plain_row_routes_keep_no_history_and_index_current_text() {
    for route in [Route::Direct, Route::Physical] {
        let engine = crate::query::engine::test_engine().await;
        engine
            .execute_sql("CREATE COLLECTION docs WITH (crdt=true)")
            .await
            .expect("collection");
        write(&engine, route, "d1", Some((r#"{"v":"alpha"}"#, false)))
            .await
            .expect("insert");
        write(&engine, route, "d1", Some((r#"{"v":"bravo"}"#, true)))
            .await
            .expect("merge");
        assert!(versions(&engine).await.is_empty());
        let params = nodedb_types::text_search::TextSearchParams::default();
        {
            let manager = engine.fts_state.manager.lock().expect("text manager");
            assert!(
                manager
                    .search("docs", "", "alpha", 10, &params)
                    .expect("alpha")
                    .is_empty()
            );
            assert_eq!(
                manager
                    .search("docs", "", "bravo", 10, &params)
                    .expect("bravo")
                    .len(),
                1
            );
        }
        write(&engine, route, "d1", None).await.expect("delete");
        assert!(versions(&engine).await.is_empty());
        assert!(
            engine
                .fts_state
                .manager
                .lock()
                .expect("text manager")
                .search("docs", "", "bravo", 10, &params)
                .expect("deleted text")
                .is_empty()
        );
    }
}

async fn empty_fault_db() -> (
    Arc<NodeDbLite<HistoryFaultStorage>>,
    Arc<HistoryFaultControl>,
) {
    let mode = Arc::new(HistoryFaultControl::default());
    let storage = HistoryFaultStorage {
        inner: PagedbStorageMem::open_in_memory().await.expect("storage"),
        mode: mode.clone(),
    };
    let db = NodeDbLite::open_with_config(
        storage,
        LiteConfig {
            auto_flush_ms: 0,
            sync_enabled: true,
            ..LiteConfig::default()
        },
    )
    .await
    .expect("open");
    db.execute_sql(
        "CREATE COLLECTION docs WITH (crdt=true, bitemporal=true)",
        &[],
    )
    .await
    .expect("collection");
    (db, mode)
}

async fn fault_db() -> (
    Arc<NodeDbLite<HistoryFaultStorage>>,
    Arc<HistoryFaultControl>,
) {
    let (db, mode) = empty_fault_db().await;
    write(
        &db.query_engine,
        Route::Direct,
        "d1",
        Some((r#"{"v":"original","kept":"retained"}"#, false)),
    )
    .await
    .expect("insert");
    (db, mode)
}

fn assert_restored(db: &NodeDbLite<HistoryFaultStorage>) {
    let mut peer = crate::engine::crdt::CrdtEngine::new(987).expect("peer");
    for delta in db.pending_crdt_deltas().expect("deltas") {
        peer.import_remote(&delta.collection, &delta.delta_bytes)
            .expect("replay");
    }
    let engine = db.query_engine.crdt.lock().expect("crdt");
    assert_eq!(peer.read("docs", "d1"), engine.read("docs", "d1"));
    let Some(LoroValue::Map(row)) = peer.read("docs", "d1") else {
        panic!("row map")
    };
    assert_eq!(row.get("v"), Some(&LoroValue::String("original".into())));
    assert_eq!(row.get("kept"), Some(&LoroValue::String("retained".into())));
    assert!(!peer.exists("docs", "fresh"));
    assert!(!engine.exists("docs", "fresh"));
}

#[tokio::test]
async fn row_history_errors_and_cancellation_restore_rows_and_replicas() {
    for route in [Route::Direct, Route::Physical] {
        let (db, mode) = fault_db().await;
        let original = versions(&db.query_engine).await;
        let pending_before = commit::pending(&db);
        for (id, fields) in [
            ("fresh", Some((r#"{"v":"new"}"#, false))),
            ("d1", Some((r#"{"v":"changed"}"#, false))),
            ("d1", Some((r#"{"v":"changed"}"#, true))),
            ("d1", None),
        ] {
            for fault in [1, 4] {
                mode.store(fault, Ordering::SeqCst);
                let mut pending = Box::pin(write(&db.query_engine, route, id, fields));
                if fault == 1 {
                    let error = pending.await.expect_err("history error");
                    assert!(
                        error
                            .to_string()
                            .contains("injected document history write error"),
                        "{error}"
                    );
                } else {
                    assert!(
                        tokio::time::timeout(Duration::from_millis(20), &mut pending)
                            .await
                            .is_err()
                    );
                    drop(pending);
                }
                mode.store(0, Ordering::SeqCst);
                assert_restored(&db);
                assert_eq!(commit::pending(&db), pending_before);
                assert_eq!(versions(&db.query_engine).await, original);
                assert_text(&db.query_engine, i64::MAX, "original", true);
                assert_text(&db.query_engine, i64::MAX, "changed", false);
            }
        }
        write(
            &db.query_engine,
            route,
            "fresh",
            Some((r#"{"v":"next"}"#, false)),
        )
        .await
        .expect("next writer");
        db.shutdown().await;
    }
}

#[tokio::test]
async fn a_cancelled_row_write_restores_rows_before_admitting_the_next_writer() {
    for route in [Route::Direct, Route::Physical] {
        let (db, mode) = fault_db().await;
        mode.store(4, Ordering::SeqCst);
        let mut pending = Box::pin(write(&db.query_engine, route, "d1", None));
        assert!(
            tokio::time::timeout(Duration::from_millis(20), &mut pending)
                .await
                .is_err()
        );
        let mut next = Box::pin(write(&db.query_engine, route, "fresh", None));
        assert!(
            tokio::time::timeout(Duration::from_millis(20), &mut next)
                .await
                .is_err()
        );
        drop(pending);
        mode.store(0, Ordering::SeqCst);
        assert_restored(&db);
        assert_eq!(next.await.expect("next writer").rows_affected, 0);
        db.shutdown().await;
    }
}

#[tokio::test]
async fn row_history_and_text_survive_durable_reopen() {
    let directory = tempfile::tempdir().expect("directory");
    let history;
    {
        let storage =
            crate::PagedbStorageDefault::open(directory.path(), crate::Encryption::Plaintext)
                .await
                .expect("storage");
        let db = NodeDbLite::open_with_config(
            storage,
            LiteConfig {
                auto_flush_ms: 0,
                sync_enabled: false,
                ..LiteConfig::default()
            },
        )
        .await
        .expect("open");
        db.execute_sql(
            "CREATE COLLECTION docs WITH (crdt=true, bitemporal=true)",
            &[],
        )
        .await
        .expect("collection");
        write(
            &db.query_engine,
            Route::Direct,
            "d1",
            Some((r#"{"v":"alpha"}"#, false)),
        )
        .await
        .expect("insert");
        write(
            &db.query_engine,
            Route::Physical,
            "d1",
            Some((r#"{"v":"bravo"}"#, false)),
        )
        .await
        .expect("replace");
        write(&db.query_engine, Route::Physical, "d1", None)
            .await
            .expect("delete");
        history = versions(&db.query_engine).await;
        db.shutdown().await;
    }
    let storage = crate::PagedbStorageDefault::open(directory.path(), crate::Encryption::Plaintext)
        .await
        .expect("reopen storage");
    let db = NodeDbLite::open_with_config(
        storage,
        LiteConfig {
            auto_flush_ms: 0,
            sync_enabled: false,
            ..LiteConfig::default()
        },
    )
    .await
    .expect("reopen");
    assert_eq!(versions(&db.query_engine).await, history);
    assert_text(&db.query_engine, history[0].0, "alpha", true);
    assert_text(&db.query_engine, history[1].0, "bravo", true);
    assert_text(&db.query_engine, history[2].0, "bravo", false);
    assert!(
        db.execute_sql("SELECT id FROM docs", &[])
            .await
            .expect("current")
            .rows
            .is_empty()
    );
    db.shutdown().await;
}

/// A reserved temporal field refuses every row write, on a bitemporal and a
/// plain collection. The row, its history and the pending deltas stay as
/// they were.
#[tokio::test]
async fn a_reserved_field_refuses_every_crdt_row_write() {
    for options in ["crdt=true, bitemporal=true", "crdt=true"] {
        for route in [Route::Direct, Route::Physical] {
            let engine = crate::query::engine::test_engine().await;
            engine
                .execute_sql(&format!("CREATE COLLECTION docs WITH ({options})"))
                .await
                .expect("collection");
            let pending = engine.crdt.lock().expect("crdt").pending_deltas().len();
            for field in ["_ts_system", "_ts_valid_from", "_ts_valid_until"] {
                let body = format!(r#"{{"v":"alpha","{field}":1000}}"#);
                for partial in [false, true] {
                    let err = write(&engine, route, "d1", Some((&body, partial)))
                        .await
                        .expect_err("a reserved field refuses the write");
                    assert!(
                        matches!(&err, LiteError::ConstraintViolation { detail, .. }
                            if detail.contains(field)),
                        "{options} {route:?} {field}: {err:?}"
                    );
                }
            }
            let native = engine
                .crdt
                .lock()
                .expect("crdt")
                .upsert(
                    "docs",
                    "d1",
                    &[
                        ("v", LoroValue::String("alpha".into())),
                        ("_ts_valid_until", LoroValue::I64(1_000)),
                    ],
                )
                .expect_err("a native write naming a reserved field is refused");
            assert!(
                matches!(&native, LiteError::ConstraintViolation { .. }),
                "{options}: {native:?}"
            );
            {
                let crdt = engine.crdt.lock().expect("crdt");
                assert!(crdt.read("docs", "d1").is_none(), "{options} {route:?}");
                assert_eq!(crdt.pending_deltas().len(), pending, "{options} {route:?}");
            }
            assert!(versions(&engine).await.is_empty(), "{options} {route:?}");
        }
    }
}

#[path = "doc_row_nested_tests.rs"]
mod nested;

#[path = "doc_row_policy_tests.rs"]
mod policy;

#[path = "doc_row_projection_tests.rs"]
mod projection;

#[path = "doc_row_materialization_tests.rs"]
mod materialization;

#[path = "doc_row_commit_tests.rs"]
mod commit;
