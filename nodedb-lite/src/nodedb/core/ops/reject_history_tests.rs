// SPDX-License-Identifier: Apache-2.0

//! A local delta Origin rejects rolls back through one durable commit.

use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use nodedb_client::NodeDb;
use nodedb_types::document::Document;
use nodedb_types::sync::compensation::CompensationHint;
use nodedb_types::value::Value;

use crate::engine::crdt::CrdtEngine;
use crate::nodedb::{LockExt, NodeDbLite};
use crate::query::test_storage::{HistoryFaultControl, HistoryFaultStorage};
use crate::runtime::system_ordinal_now;
use crate::storage::engine::StorageEngine;
use crate::storage::pagedb_storage::PagedbStorageMem;
use crate::sync::SyncDelegate;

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

async fn values<S: StorageEngine>(db: &NodeDbLite<S>, sql: &str) -> Vec<Vec<Value>> {
    db.execute_sql(sql, &[]).await.expect("select").rows
}

fn text(value: &str) -> Vec<Vec<Value>> {
    vec![vec![Value::String(value.into())]]
}

/// Write `d1` locally with `v = value`, and return the write's pending mutation.
async fn local_write<S: StorageEngine>(db: &NodeDbLite<S>, value: &str) -> u64 {
    let mut document = Document::new("d1");
    document.set("v", Value::String(value.into()));
    db.document_put("docs", document)
        .await
        .expect("local write");
    db.pending_crdt_deltas()
        .expect("pending")
        .iter()
        .rev()
        .find(|delta| delta.collection == "docs")
        .expect("pending local delta")
        .mutation_id
}

fn is_pending<S: StorageEngine>(db: &NodeDbLite<S>, mutation_id: u64) -> bool {
    db.pending_crdt_deltas()
        .expect("pending")
        .iter()
        .any(|delta| delta.mutation_id == mutation_id)
}

/// Land `d1` with `v = "synced"` as an Origin delta from another peer.
async fn synced_row<S: StorageEngine>(db: &NodeDbLite<S>) {
    let mut origin = CrdtEngine::new(42).expect("origin engine");
    origin
        .upsert(
            "docs",
            "d1",
            &[("v", loro::LoroValue::String("synced".into()))],
        )
        .expect("origin upsert");
    let delta = origin
        .pending_deltas()
        .last()
        .expect("origin delta")
        .delta_bytes
        .clone();
    db.import_remote_deltas("docs", &delta, &super::remote_history_tests::all_time("d1"))
        .await
        .expect("import synced row");
}

/// A rejected local insert leaves `SELECT` in a bitemporal collection. A read
/// as of a time before the rejection still finds it.
#[tokio::test]
async fn a_rejected_local_insert_leaves_a_bitemporal_collection() {
    let db = open_db(BITEMPORAL).await;
    let mutation_id = local_write(&db, "local").await;
    assert_eq!(values(&db, "SELECT v FROM docs").await, text("local"));
    let before_reject = nodedb_types::ordinal_to_ms(system_ordinal_now());
    tokio::time::sleep(Duration::from_millis(5)).await;

    db.reject_delta(mutation_id).await.expect("reject");

    assert!(values(&db, "SELECT v FROM docs").await.is_empty());
    assert!(!db.crdt.lock_or_recover().exists("docs", "d1"));
    assert!(!is_pending(&db, mutation_id));
    assert_eq!(
        values(
            &db,
            &format!("SELECT v FROM docs AS OF SYSTEM TIME {before_reject}")
        )
        .await,
        text("local")
    );
}

/// A rejected local update of a synced row restores the synced value in
/// Loro, in `SELECT`, and as a new history version.
#[tokio::test]
async fn a_rejected_update_restores_the_synced_row() {
    let db = open_db(BITEMPORAL).await;
    synced_row(&db).await;
    let mutation_id = local_write(&db, "local").await;
    assert_eq!(values(&db, "SELECT v FROM docs").await, text("local"));

    db.reject_delta(mutation_id).await.expect("reject");

    assert_eq!(values(&db, "SELECT v FROM docs").await, text("synced"));
    let versions = values(&db, "SELECT v FROM docs AS OF SYSTEM TIME NULL").await;
    assert_eq!(versions.len(), 3, "synced, local and restored versions");
    assert!(!is_pending(&db, mutation_id));
}

/// A plain CRDT collection drops a rejected insert and restores a rejected
/// update, with no history to keep.
#[tokio::test]
async fn a_plain_collection_rolls_back_a_rejected_delta() {
    let db = open_db(PLAIN).await;
    let insert = local_write(&db, "local").await;
    db.reject_delta(insert).await.expect("reject insert");
    assert!(values(&db, "SELECT v FROM docs").await.is_empty());
    assert!(!is_pending(&db, insert));

    // A fresh replica: the rollback above authored a local delete of `d1`
    // that outranks a concurrent Origin insert of the same id.
    let db = open_db(PLAIN).await;
    synced_row(&db).await;
    let update = local_write(&db, "local").await;
    db.reject_delta(update).await.expect("reject update");
    assert_eq!(values(&db, "SELECT v FROM docs").await, text("synced"));
}

/// A policy rejection that escalates rolls the row back through the same
/// commit, so a bitemporal `SELECT` drops it.
#[tokio::test]
async fn an_escalated_policy_rejection_rolls_back_history() {
    let db = open_db(BITEMPORAL).await;
    let mutation_id = local_write(&db, "local").await;

    SyncDelegate::reject_with_policy(
        db.as_ref(),
        mutation_id,
        &CompensationHint::PermissionDenied,
    )
    .await;

    assert!(values(&db, "SELECT v FROM docs").await.is_empty());
    assert!(!db.crdt.lock_or_recover().exists("docs", "d1"));
    assert!(!is_pending(&db, mutation_id));
}

/// A renaming policy rejection sets the conflicting field to its suffixed
/// value through one commit, and the delta retires.
#[tokio::test]
async fn a_renaming_policy_rejection_commits_the_renamed_field() {
    let db = open_db(BITEMPORAL).await;
    let mutation_id = local_write(&db, "local").await;

    SyncDelegate::reject_with_policy(
        db.as_ref(),
        mutation_id,
        &CompensationHint::UniqueViolation {
            field: "v".into(),
            conflicting_value: "local".into(),
        },
    )
    .await;

    assert_eq!(values(&db, "SELECT v FROM docs").await, text("local_1"));
    assert!(!is_pending(&db, mutation_id));
}

/// A deferring policy rejection keeps the row and keeps the delta queued
/// for retry.
#[tokio::test]
async fn a_deferring_policy_rejection_keeps_the_row_and_the_delta() {
    let db = open_db(BITEMPORAL).await;
    let mutation_id = local_write(&db, "local").await;

    SyncDelegate::reject_with_policy(
        db.as_ref(),
        mutation_id,
        &CompensationHint::ForeignKeyMissing {
            referenced_id: "parent".into(),
        },
    )
    .await;

    assert_eq!(values(&db, "SELECT v FROM docs").await, text("local"));
    assert!(db.crdt.lock_or_recover().exists("docs", "d1"));
    assert!(is_pending(&db, mutation_id));
}

/// A failed history write leaves Loro, history and the pending queue as
/// they were, and the error surfaces from the reject. A retry then commits.
#[tokio::test]
async fn a_failed_rollback_commit_changes_nothing() {
    let control = Arc::new(HistoryFaultControl::default());
    let storage = HistoryFaultStorage {
        inner: PagedbStorageMem::open_in_memory()
            .await
            .expect("open in-memory storage"),
        mode: Arc::clone(&control),
    };
    let db = NodeDbLite::open(storage).await.expect("open NodeDbLite");
    db.execute_sql(BITEMPORAL, &[]).await.expect("collection");
    let mutation_id = local_write(&db, "local").await;

    control.store(FAIL_HISTORY, Ordering::SeqCst);
    db.reject_delta(mutation_id)
        .await
        .expect_err("the tombstone write is refused");
    assert!(db.crdt.lock_or_recover().exists("docs", "d1"));
    assert_eq!(values(&db, "SELECT v FROM docs").await, text("local"));
    assert!(is_pending(&db, mutation_id));

    control.store(0, Ordering::SeqCst);
    db.reject_delta(mutation_id)
        .await
        .expect("reject after recovery");
    assert!(!db.crdt.lock_or_recover().exists("docs", "d1"));
    assert!(values(&db, "SELECT v FROM docs").await.is_empty());
    assert!(!is_pending(&db, mutation_id));
}
