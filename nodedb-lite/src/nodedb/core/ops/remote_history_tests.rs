// SPDX-License-Identifier: Apache-2.0

//! Inbound sync rows reach the native history of a bitemporal collection.

use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use nodedb_client::NodeDb;
use nodedb_types::value::Value;

use crate::engine::crdt::CrdtEngine;
use crate::nodedb::{LockExt, NodeDbLite};
use crate::query::test_storage::{HistoryFaultControl, HistoryFaultStorage};
use crate::runtime::{now_millis_i64, system_ordinal_now};
use crate::storage::engine::StorageEngine;
use crate::storage::pagedb_storage::PagedbStorageMem;
use crate::sync::RemoteRow;
use crate::sync::shape_snapshot::{ShapeRowScope, decode_snapshot_rows};

/// The interval list a remote delta names for row `id`: all time.
pub(super) fn all_time(id: &str) -> Vec<nodedb_types::sync::wire::RowValidInterval> {
    vec![nodedb_types::sync::wire::RowValidInterval {
        document_id: id.to_owned(),
        valid_from_ms: i64::MIN,
        valid_until_ms: i64::MAX,
    }]
}

const BITEMPORAL: &str = "CREATE COLLECTION docs WITH (crdt=true, bitemporal=true)";
const PLAIN: &str = "CREATE COLLECTION docs WITH (crdt=true)";

/// The fault mode that refuses every batch carrying a document history version.
const FAIL_HISTORY: u8 = 1;

async fn open_db(definition: &str) -> Arc<NodeDbLite<PagedbStorageMem>> {
    let storage = PagedbStorageMem::open_in_memory()
        .await
        .expect("open in-memory storage");
    let db = NodeDbLite::open(storage).await.expect("open NodeDbLite");
    db.execute_sql(definition, &[]).await.expect("collection");
    db
}

async fn open_fault_db() -> (
    Arc<NodeDbLite<HistoryFaultStorage>>,
    Arc<HistoryFaultControl>,
) {
    let control = Arc::new(HistoryFaultControl::default());
    let storage = HistoryFaultStorage {
        inner: PagedbStorageMem::open_in_memory()
            .await
            .expect("open in-memory storage"),
        mode: Arc::clone(&control),
    };
    let db = NodeDbLite::open(storage).await.expect("open NodeDbLite");
    db.execute_sql(BITEMPORAL, &[]).await.expect("collection");
    (db, control)
}

async fn values<S: StorageEngine>(db: &NodeDbLite<S>, sql: &str) -> Vec<Vec<Value>> {
    db.execute_sql(sql, &[]).await.expect("select").rows
}

fn text(value: &str) -> Vec<Vec<Value>> {
    vec![vec![Value::String(value.into())]]
}

fn row(value: &str) -> Vec<u8> {
    nodedb_types::json_to_msgpack(&serde_json::json!({ "v": value })).expect("encode row")
}

/// An Origin peer that authors `docs` rows as Loro deltas.
fn origin() -> CrdtEngine {
    CrdtEngine::new(42).expect("origin engine")
}

fn upsert(origin: &mut CrdtEngine, id: &str, value: &str) -> Vec<u8> {
    origin
        .upsert("docs", id, &[("v", loro::LoroValue::String(value.into()))])
        .expect("origin upsert");
    last_delta(origin)
}

fn last_delta(origin: &CrdtEngine) -> Vec<u8> {
    origin
        .pending_deltas()
        .last()
        .expect("origin delta")
        .delta_bytes
        .clone()
}

/// A synced delta row reads back through `SELECT`, and a synced delete
/// removes it, on a bitemporal and on a plain CRDT collection.
#[tokio::test]
async fn a_synced_delta_row_and_its_delete_are_visible() {
    for definition in [BITEMPORAL, PLAIN] {
        let db = open_db(definition).await;
        let mut origin = origin();
        db.import_remote_deltas("docs", &upsert(&mut origin, "d1", "one"), &all_time("d1"))
            .await
            .expect("import upsert");
        assert_eq!(
            values(&db, "SELECT v FROM docs").await,
            text("one"),
            "{definition}"
        );

        origin.delete("docs", "d1").expect("origin delete");
        db.import_remote_deltas("docs", &last_delta(&origin), &[])
            .await
            .expect("import delete");
        assert!(
            values(&db, "SELECT v FROM docs").await.is_empty(),
            "{definition}"
        );
    }
}

/// A synced row joins history at its import. A read as of an earlier time
/// finds nothing, and the synced delete ends the version.
#[tokio::test]
async fn a_synced_delta_row_joins_history_at_its_import() {
    let db = open_db(BITEMPORAL).await;
    let mut origin = origin();
    let before = now_millis_i64() - 1;
    db.import_remote_deltas("docs", &upsert(&mut origin, "d1", "one"), &all_time("d1"))
        .await
        .expect("import upsert");
    let imported = nodedb_types::ordinal_to_ms(system_ordinal_now());
    tokio::time::sleep(Duration::from_millis(5)).await;
    origin.delete("docs", "d1").expect("origin delete");
    db.import_remote_deltas("docs", &last_delta(&origin), &[])
        .await
        .expect("import delete");

    let as_of = |ms: i64| format!("SELECT v FROM docs AS OF SYSTEM TIME {ms}");
    assert!(values(&db, &as_of(before)).await.is_empty());
    assert_eq!(values(&db, &as_of(imported)).await, text("one"));
    assert!(values(&db, "SELECT v FROM docs").await.is_empty());
}

/// A pushed row post-image and a pushed delete reach `SELECT` on a
/// bitemporal and on a plain CRDT collection.
#[tokio::test]
async fn a_pushed_row_and_its_delete_are_visible() {
    for definition in [BITEMPORAL, PLAIN] {
        let db = open_db(definition).await;
        db.apply_remote_row("docs", "p1", RemoteRow::all_time(&row("pushed")))
            .await
            .expect("apply row");
        assert_eq!(
            values(&db, "SELECT v FROM docs").await,
            text("pushed"),
            "{definition}"
        );
        db.apply_remote_row("docs", "p1", RemoteRow::Delete)
            .await
            .expect("apply delete");
        assert!(
            values(&db, "SELECT v FROM docs").await.is_empty(),
            "{definition}"
        );
        assert!(db.pending_crdt_deltas().expect("pending").is_empty());
    }
}

/// A peer delta applied through the CRDT apply operation reaches history.
#[tokio::test]
async fn a_peer_delta_apply_reaches_history() {
    let db = open_db(BITEMPORAL).await;
    let mut origin = origin();
    crate::query::crdt_ops::write::handle_apply(
        &db.query_engine,
        crate::query::crdt_ops::write::PeerDelta {
            collection: "docs",
            document_id: "d1",
            delta: &upsert(&mut origin, "d1", "one"),
            mutation_id: 0,
            valid_time: Default::default(),
        },
    )
    .await
    .expect("apply peer delta");
    assert_eq!(values(&db, "SELECT v FROM docs").await, text("one"));
}

/// A re-delivered delta or row push changes no row, so it adds no version.
/// A later change of the row adds one.
#[tokio::test]
async fn a_redelivered_change_adds_no_row_version() {
    let db = open_db(BITEMPORAL).await;
    let mut origin = origin();
    let delta = upsert(&mut origin, "d1", "one");
    for _ in 0..2 {
        db.import_remote_deltas("docs", &delta, &all_time("d1"))
            .await
            .expect("import delta");
        db.apply_remote_row("docs", "p1", RemoteRow::all_time(&row("pushed")))
            .await
            .expect("apply row");
    }
    let versions = "SELECT v FROM docs AS OF SYSTEM TIME NULL";
    assert_eq!(values(&db, versions).await.len(), 2);

    db.import_remote_deltas("docs", &upsert(&mut origin, "d1", "two"), &all_time("d1"))
        .await
        .expect("import change");
    assert_eq!(values(&db, versions).await.len(), 3);
}

/// A collection resync lands its rows in history and ends the history of a
/// row it lacks.
#[tokio::test]
async fn a_shape_snapshot_lands_and_removes_rows_in_history() {
    let db = open_db(BITEMPORAL).await;
    db.apply_remote_row("docs", "gone", RemoteRow::all_time(&row("gone")))
        .await
        .expect("seed synced row");
    let rows = decode_snapshot_rows(
        &nodedb_types::json_to_msgpack(&serde_json::json!([
            {
                "id": "kept",
                "data": { "v": "kept" },
                "valid_from_ms": i64::MIN,
                "valid_until_ms": i64::MAX,
            }
        ]))
        .expect("encode snapshot"),
    )
    .expect("decode snapshot");

    let applied = db
        .apply_shape_snapshot_rows("docs", rows, &ShapeRowScope::whole_collection())
        .await
        .expect("apply snapshot");

    assert_eq!((applied.applied, applied.removed), (1, 1));
    assert_eq!(values(&db, "SELECT v FROM docs").await, text("kept"));
}

/// A `users` collection with a unique `email` index and an unsynced local
/// row `local` that holds `a@x`. Returns the local row's pending mutation.
async fn users_with_pending_local_email() -> (Arc<NodeDbLite<PagedbStorageMem>>, u64) {
    let db = open_db("CREATE COLLECTION users WITH (crdt=true)").await;
    db.execute_sql("CREATE UNIQUE INDEX idx_email ON users (email)", &[])
        .await
        .expect("unique index");
    let mut local = nodedb_types::document::Document::new("local");
    local.set("email", Value::String("a@x".into()));
    db.document_put("users", local).await.expect("local write");
    let pending = db.pending_crdt_deltas().expect("pending");
    let mutation_id = pending
        .iter()
        .find(|delta| delta.collection == "users")
        .expect("pending local delta")
        .mutation_id;
    (db, mutation_id)
}

fn email_holders(db: &NodeDbLite<PagedbStorageMem>) -> Vec<String> {
    let def = db
        .query_engine
        .indexes
        .def_named("idx_email")
        .expect("index definition");
    let mut ids = db
        .query_engine
        .indexes
        .lookup_eq(&def, &Value::String("a@x".into()));
    ids.sort();
    ids
}

async fn ids_with_email(db: &NodeDbLite<PagedbStorageMem>) -> Vec<Value> {
    let mut ids: Vec<Value> = values(db, "SELECT id FROM users WHERE email = 'a@x'")
        .await
        .into_iter()
        .filter_map(|row| row.into_iter().next())
        .collect();
    ids.sort_by_key(|id| format!("{id:?}"));
    ids
}

/// An Origin delta whose value collides with an unsynced local unique entry
/// still applies. `SELECT` and the unique index both reach Origin's row.
/// Origin's rejection of the local delta then leaves Origin's row alone.
#[tokio::test]
async fn an_origin_delta_wins_a_local_unique_collision() {
    let (db, local_mutation) = users_with_pending_local_email().await;
    let mut origin = CrdtEngine::new(42).expect("origin engine");
    origin
        .upsert(
            "users",
            "remote",
            &[("email", loro::LoroValue::String("a@x".into()))],
        )
        .expect("origin upsert");
    db.import_remote_deltas("users", &last_delta(&origin), &all_time("remote"))
        .await
        .expect("an authoritative delta is not refused");

    assert_eq!(email_holders(&db), ["local", "remote"]);
    assert!(
        ids_with_email(&db)
            .await
            .contains(&Value::String("remote".into()))
    );

    db.reject_delta(local_mutation)
        .await
        .expect("Origin rejects the local row");
    assert_eq!(email_holders(&db), ["remote"]);
    assert_eq!(
        ids_with_email(&db).await,
        vec![Value::String("remote".into())]
    );

    let mut duplicate = nodedb_types::document::Document::new("again");
    duplicate.set("email", Value::String("a@x".into()));
    let error = db
        .document_put("users", duplicate)
        .await
        .expect_err("a local write keeps its unique refusal");
    assert!(error.to_string().contains("unique"), "{error}");
}

/// A pushed Origin row whose value collides with an unsynced local unique
/// entry still applies, and the unique index reaches it.
#[tokio::test]
async fn an_origin_row_push_wins_a_local_unique_collision() {
    let (db, _) = users_with_pending_local_email().await;
    let pushed =
        nodedb_types::json_to_msgpack(&serde_json::json!({ "email": "a@x" })).expect("encode row");
    db.apply_remote_row("users", "pushed", RemoteRow::all_time(&pushed))
        .await
        .expect("an authoritative row push is not refused");

    assert_eq!(email_holders(&db), ["local", "pushed"]);
    assert!(
        ids_with_email(&db)
            .await
            .contains(&Value::String("pushed".into()))
    );
}

/// A failed history write leaves the live Loro document unchanged, so
/// `SELECT` and Loro agree. The same delta lands once storage recovers.
#[tokio::test]
async fn a_failed_history_write_leaves_a_synced_delta_unapplied() {
    let (db, control) = open_fault_db().await;
    let mut origin = origin();
    let delta = upsert(&mut origin, "d1", "one");

    control.store(FAIL_HISTORY, Ordering::SeqCst);
    db.import_remote_deltas("docs", &delta, &all_time("d1"))
        .await
        .expect_err("the history write is refused");
    assert!(!db.crdt.lock_or_recover().exists("docs", "d1"));
    assert!(values(&db, "SELECT v FROM docs").await.is_empty());

    control.store(0, Ordering::SeqCst);
    db.import_remote_deltas("docs", &delta, &all_time("d1"))
        .await
        .expect("import after recovery");
    assert!(db.crdt.lock_or_recover().exists("docs", "d1"));
    assert_eq!(values(&db, "SELECT v FROM docs").await, text("one"));
}

/// A failed history write leaves a pushed row and a pushed delete
/// unapplied in Loro, so `SELECT` and Loro agree.
#[tokio::test]
async fn a_failed_history_write_leaves_a_pushed_row_unapplied() {
    let (db, control) = open_fault_db().await;

    control.store(FAIL_HISTORY, Ordering::SeqCst);
    db.apply_remote_row("docs", "p1", RemoteRow::all_time(&row("pushed")))
        .await
        .expect_err("the history write is refused");
    assert!(!db.crdt.lock_or_recover().exists("docs", "p1"));
    assert!(values(&db, "SELECT v FROM docs").await.is_empty());

    control.store(0, Ordering::SeqCst);
    db.apply_remote_row("docs", "p1", RemoteRow::all_time(&row("pushed")))
        .await
        .expect("apply after recovery");
    control.store(FAIL_HISTORY, Ordering::SeqCst);
    db.apply_remote_row("docs", "p1", RemoteRow::Delete)
        .await
        .expect_err("the tombstone write is refused");
    assert!(db.crdt.lock_or_recover().exists("docs", "p1"));
    assert_eq!(values(&db, "SELECT v FROM docs").await, text("pushed"));
}
