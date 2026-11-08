// SPDX-License-Identifier: Apache-2.0

//! Source queue durability uses changed entries and exact retirement receipts.

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use nodedb_client::NodeDb;
use nodedb_types::document::Document;
use nodedb_types::{Namespace, Value};

use crate::engine::crdt::CrdtEngine;
use crate::nodedb::{LockExt, SyncGate};
use crate::storage::engine::{StorageEngine, WriteOp};
use crate::{Encryption, LiteConfig, NodeDbLite, PagedbStorageDefault};

#[path = "source_queue_storage.rs"]
mod storage;
use storage::{QueueIo, QueueStorage};

async fn open(path: &std::path::Path, io: Arc<QueueIo>) -> Arc<NodeDbLite<QueueStorage>> {
    let inner = PagedbStorageDefault::open(path, Encryption::Plaintext)
        .await
        .unwrap();
    NodeDbLite::open_with_config(
        QueueStorage { inner, io },
        LiteConfig {
            auto_flush_ms: 0,
            sync_enabled: false,
            ..LiteConfig::default()
        },
    )
    .await
    .unwrap()
}

fn document(id: &str) -> Document {
    let mut document = Document::new(id);
    document.set("v", Value::String(id.to_owned()));
    document
}

struct LocalOnly;
impl SyncGate for LocalOnly {
    fn should_sync(&self, _collection: &str, _fields: &HashMap<String, Value>) -> bool {
        false
    }
}

#[tokio::test]
async fn source_writes_neither_read_clean_queue_payloads_nor_rewrite_its_bulk_image() {
    let directory = tempfile::tempdir().unwrap();
    let io = Arc::new(QueueIo::default());
    let db = open(directory.path(), Arc::clone(&io)).await;
    for id in 0..24 {
        db.document_put("backlog", document(&id.to_string()))
            .await
            .unwrap();
    }
    assert_eq!(db.pending_crdt_deltas().unwrap().len(), 24);
    io.reset();
    db.document_put("next", document("one")).await.unwrap();
    assert_eq!(io.scans.load(Ordering::SeqCst), 0);
    assert_eq!(io.gets.load(Ordering::SeqCst), 0);
    assert_eq!(io.puts.load(Ordering::SeqCst), 1);
    assert!(io.put_bytes.load(Ordering::SeqCst) < 4096);
    assert_eq!(io.bulk_puts.load(Ordering::SeqCst), 0);
    db.set_sync_gate(Arc::new(LocalOnly));
    io.reset();
    db.document_put("local", document("two")).await.unwrap();
    assert_eq!(io.scans.load(Ordering::SeqCst), 0);
    assert_eq!(io.gets.load(Ordering::SeqCst), 0);
    assert_eq!(io.puts.load(Ordering::SeqCst), 0);
    assert_eq!(io.put_bytes.load(Ordering::SeqCst), 0);
    assert_eq!(io.bulk_puts.load(Ordering::SeqCst), 0);
    assert_eq!(db.pending_crdt_deltas().unwrap().len(), 25);
    db.shutdown().await;
}

#[tokio::test]
async fn legacy_queue_materializes_incrementally_and_last_ack_cannot_restore_the_old_bulk() {
    let directory = tempfile::tempdir().unwrap();
    let io = Arc::new(QueueIo::default());
    let db = open(directory.path(), Arc::clone(&io)).await;
    for id in ["a", "b"] {
        db.document_put("docs", document(id)).await.unwrap();
    }
    let expected = db.pending_crdt_deltas().unwrap();
    // Build the existing legacy-only queue shape from its canonical serializer.
    let bulk = db
        .crdt
        .lock_or_recover()
        .serialize_pending_deltas()
        .unwrap();
    let mut fixture = vec![WriteOp::Put {
        ns: Namespace::Crdt,
        key: b"crdt:pending_deltas".to_vec(),
        value: bulk,
    }];
    fixture.extend(expected.iter().map(|delta| WriteOp::Delete {
        ns: Namespace::Crdt,
        key: CrdtEngine::delta_storage_key(delta.mutation_id),
    }));
    db.storage.batch_write(&fixture).await.unwrap();
    db.shutdown().await;
    drop(db);

    let db = open(directory.path(), Arc::clone(&io)).await;
    assert_eq!(db.pending_crdt_deltas().unwrap().len(), 2);
    db.set_sync_gate(Arc::new(LocalOnly));
    io.reset();
    db.document_put("local", document("first")).await.unwrap();
    assert_eq!(io.puts.load(Ordering::SeqCst), 2);
    assert_eq!(io.scans.load(Ordering::SeqCst), 0);
    assert_eq!(io.bulk_puts.load(Ordering::SeqCst), 0);
    assert!(
        db.storage
            .get(Namespace::Crdt, b"crdt:pending_deltas")
            .await
            .unwrap()
            .is_none()
    );
    for delta in &expected {
        assert!(
            db.storage
                .get(
                    Namespace::Crdt,
                    &CrdtEngine::delta_storage_key(delta.mutation_id)
                )
                .await
                .unwrap()
                .is_some()
        );
        db.acknowledge_deltas(delta.mutation_id).unwrap();
    }
    io.fail_batch.store(true, Ordering::SeqCst);
    assert!(db.document_put("local", document("retry")).await.is_err());
    assert_eq!(db.crdt.lock_or_recover().pending_retirements().count(), 2);
    db.document_put("local", document("retry")).await.unwrap();
    assert_eq!(db.crdt.lock_or_recover().pending_retirements().count(), 0);
    assert!(
        db.storage
            .scan_prefix(Namespace::Crdt, b"delta:")
            .await
            .unwrap()
            .is_empty()
    );
    assert!(
        db.storage
            .get(Namespace::Crdt, b"crdt:pending_deltas")
            .await
            .unwrap()
            .is_none()
    );
    db.shutdown().await;
    drop(db);

    let db = open(directory.path(), io).await;
    assert!(db.pending_crdt_deltas().unwrap().is_empty());
    for id in ["a", "b"] {
        assert!(db.document_get("docs", id).await.unwrap().is_some());
    }
    assert!(db.document_get("local", "retry").await.unwrap().is_some());
    db.shutdown().await;
}

#[tokio::test]
async fn global_flush_acknowledges_retirement_receipts_only_after_its_batch_commits() {
    let directory = tempfile::tempdir().unwrap();
    let io = Arc::new(QueueIo::default());
    let db = open(directory.path(), Arc::clone(&io)).await;
    db.document_put("docs", document("a")).await.unwrap();
    let id = db.pending_crdt_deltas().unwrap()[0].mutation_id;
    db.acknowledge_deltas(id).unwrap();
    io.fail_batch.store(true, Ordering::SeqCst);
    assert!(db.flush().await.is_err());
    assert_eq!(db.crdt.lock_or_recover().pending_retirements().count(), 1);
    db.flush().await.unwrap();
    assert_eq!(db.crdt.lock_or_recover().pending_retirements().count(), 0);
    assert!(
        db.storage
            .get(Namespace::Crdt, &CrdtEngine::delta_storage_key(id))
            .await
            .unwrap()
            .is_none()
    );
    db.shutdown().await;
}
