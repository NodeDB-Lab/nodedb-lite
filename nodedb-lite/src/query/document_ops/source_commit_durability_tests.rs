// SPDX-License-Identifier: Apache-2.0

//! Reopen source commits without an intervening global flush.

use std::collections::HashMap;
use std::sync::Arc;

use loro::LoroValue;
use nodedb_client::NodeDb;
use nodedb_types::Value;
use nodedb_types::document::Document;

use crate::nodedb::{LockExt, SyncGate};
use crate::{Encryption, LiteConfig, NodeDbLite, PagedbStorageDefault};

async fn open(path: &std::path::Path) -> Arc<NodeDbLite<PagedbStorageDefault>> {
    let storage = PagedbStorageDefault::open(path, Encryption::Plaintext)
        .await
        .unwrap();
    NodeDbLite::open_with_config(
        storage,
        LiteConfig {
            auto_flush_ms: 0,
            sync_enabled: true,
            ..LiteConfig::default()
        },
    )
    .await
    .unwrap()
}

fn document(id: &str, value: &str) -> Document {
    let mut document = Document::new(id);
    document.set("v", Value::String(value.to_owned()));
    document
}

#[tokio::test]
async fn prepared_write_after_flush_reopens_with_matching_native_state_and_queue() {
    let directory = tempfile::tempdir().unwrap();
    let db = open(directory.path()).await;
    db.document_put("docs", document("a", "before"))
        .await
        .unwrap();
    db.flush().await.unwrap();
    db.document_put("docs", document("a", "after"))
        .await
        .unwrap();
    let expected = db.pending_crdt_deltas().unwrap();
    db.shutdown().await;
    drop(db);

    let db = open(directory.path()).await;
    assert_eq!(
        db.document_get("docs", "a").await.unwrap().unwrap().fields["v"],
        Value::String("after".into())
    );
    let restored = db.pending_crdt_deltas().unwrap();
    assert_eq!(restored.len(), expected.len());
    for (restored, expected) in restored.iter().zip(&expected) {
        assert_eq!(restored.mutation_id, expected.mutation_id);
        assert_eq!(restored.delta_bytes, expected.delta_bytes);
    }
    db.shutdown().await;
}

struct KeepLocal;

impl SyncGate for KeepLocal {
    fn should_sync(&self, collection: &str, _fields: &HashMap<String, Value>) -> bool {
        collection != "local"
    }
}

#[tokio::test]
async fn local_only_commit_captures_unrelated_native_index_sparse_collection_and_ack_prerequisites()
{
    let directory = tempfile::tempdir().unwrap();
    let db = open(directory.path()).await;
    let mut initial = document("a", "before");
    initial.set("terms", Value::String("{1: 1.0}".into()));
    db.document_put("plain", initial).await.unwrap();
    db.execute_sql("CREATE INDEX by_plain_value ON plain (v)", &[])
        .await
        .unwrap();
    db.flush().await.unwrap();
    let acked = db.pending_crdt_deltas().unwrap()[0].mutation_id;
    db.acknowledge_deltas(acked).unwrap();
    let raw_id = {
        let mut crdt = db.crdt.lock_or_recover();
        let raw_id = crdt
            .upsert(
                "plain",
                "a",
                &[
                    ("v", LoroValue::from("raw")),
                    ("terms", LoroValue::from("{2: 5.0}")),
                ],
            )
            .unwrap();
        db.sparse_state
            .manager
            .lock_or_recover()
            .index_document_fields(
                "plain",
                "a",
                &HashMap::from([
                    ("v".to_owned(), Value::String("raw".into())),
                    ("terms".to_owned(), Value::String("{2: 5.0}".into())),
                ]),
            );
        crdt.upsert("other", "b", &[("v", LoroValue::from("other"))])
            .unwrap();
        crdt.set_pending_delta_seq(raw_id, 55);
        raw_id
    };
    db.set_sync_gate(Arc::new(KeepLocal));
    db.document_put("local", document("c", "local"))
        .await
        .unwrap();
    let expected = db.pending_crdt_deltas().unwrap();
    assert_eq!(expected.len(), 2);
    assert!(
        expected
            .iter()
            .all(|delta| delta.collection != "local" && delta.mutation_id != acked)
    );
    db.shutdown().await;
    drop(db);

    let db = open(directory.path()).await;
    assert_eq!(
        db.document_get("plain", "a").await.unwrap().unwrap().fields["v"],
        Value::String("raw".into())
    );
    assert_eq!(
        db.document_get("other", "b").await.unwrap().unwrap().fields["v"],
        Value::String("other".into())
    );
    assert_eq!(
        db.document_get("local", "c").await.unwrap().unwrap().fields["v"],
        Value::String("local".into())
    );
    let restored = db.pending_crdt_deltas().unwrap();
    assert_eq!(restored.len(), 2);
    assert!(
        restored
            .iter()
            .all(|delta| delta.mutation_id != acked && delta.collection != "local")
    );
    assert_eq!(
        restored
            .iter()
            .find(|delta| delta.mutation_id == raw_id)
            .unwrap()
            .seq,
        55
    );
    let current = db
        .execute_sql("SELECT id FROM plain WHERE v = 'raw'", &[])
        .await
        .unwrap();
    assert_eq!(current.rows.len(), 1);
    assert!(
        db.execute_sql("SELECT id FROM plain WHERE v = 'before'", &[])
            .await
            .unwrap()
            .rows
            .is_empty()
    );
    assert_eq!(
        db.sparse_search("plain", "terms", &[(2, 1.0)], 10)
            .await
            .unwrap(),
        vec![("a".into(), 5.0)]
    );
    assert!(
        db.sparse_search("plain", "terms", &[(1, 1.0)], 10)
            .await
            .unwrap()
            .is_empty()
    );
    for expected in expected {
        let delta = restored
            .iter()
            .find(|delta| delta.mutation_id == expected.mutation_id)
            .unwrap();
        assert_eq!(delta.delta_bytes, expected.delta_bytes);
    }
    db.shutdown().await;
}

#[tokio::test]
async fn source_sparse_writes_preserve_persisted_colon_pair_indexes() {
    let directory = tempfile::tempdir().unwrap();
    let db = open(directory.path()).await;
    db.sparse_insert("a:b", "c", "same", &[(7, 5.0)])
        .await
        .unwrap();
    db.flush().await.unwrap();

    let mut source = Document::new("same");
    source.set("b:c", Value::String("{7: 2.0}".into()));
    db.document_put("a", source).await.unwrap();
    assert_eq!(
        db.sparse_search("a:b", "c", &[(7, 1.0)], 10).await.unwrap(),
        vec![("same".into(), 5.0)]
    );
    db.shutdown().await;
    drop(db);

    let db = open(directory.path()).await;
    assert_eq!(
        db.sparse_search("a:b", "c", &[(7, 1.0)], 10).await.unwrap(),
        vec![("same".into(), 5.0)]
    );
    assert_eq!(
        db.sparse_search("a", "b:c", &[(7, 1.0)], 10).await.unwrap(),
        vec![("same".into(), 2.0)]
    );
    db.document_delete("a", "same").await.unwrap();
    assert_eq!(
        db.sparse_search("a:b", "c", &[(7, 1.0)], 10).await.unwrap(),
        vec![("same".into(), 5.0)]
    );
    db.shutdown().await;
    drop(db);

    let db = open(directory.path()).await;
    assert_eq!(
        db.sparse_search("a:b", "c", &[(7, 1.0)], 10).await.unwrap(),
        vec![("same".into(), 5.0)]
    );
    assert!(
        db.sparse_search("a", "b:c", &[(7, 1.0)], 10)
            .await
            .unwrap()
            .is_empty()
    );
    db.shutdown().await;
}

#[tokio::test]
async fn unflushed_manual_index_survives_reopen_beside_source_checkpoint() {
    let directory = tempfile::tempdir().unwrap();
    let db = open(directory.path()).await;
    db.sparse_insert("manual", "terms", "volatile", &[(3, 4.0)])
        .await
        .unwrap();
    let mut source = Document::new("durable");
    source.set("terms", Value::String("{3: 2.0}".into()));
    db.document_put("docs", source).await.unwrap();
    assert_eq!(
        db.sparse_search("manual", "terms", &[(3, 1.0)], 10)
            .await
            .unwrap(),
        vec![("volatile".into(), 4.0)]
    );
    assert_eq!(db.sparse_state.manager.lock_or_recover().index_count(), 2);
    db.shutdown().await;
    drop(db);

    let db = open(directory.path()).await;
    assert_eq!(
        db.sparse_search("docs", "terms", &[(3, 1.0)], 10)
            .await
            .unwrap(),
        vec![("durable".into(), 2.0)]
    );
    assert_eq!(
        db.sparse_search("manual", "terms", &[(3, 1.0)], 10)
            .await
            .unwrap(),
        vec![("volatile".into(), 4.0)]
    );
    assert_eq!(db.sparse_state.manager.lock_or_recover().index_count(), 2);
    db.shutdown().await;
}

#[tokio::test]
async fn text_checkpoint_rebuild_preserves_manual_sparse_fields_on_source_rows() {
    let directory = tempfile::tempdir().unwrap();
    let db = open(directory.path()).await;
    db.document_put("docs", document("d", "source"))
        .await
        .unwrap();
    db.sparse_insert("docs", "manual", "d", &[(9, 6.0)])
        .await
        .unwrap();
    db.flush().await.unwrap();
    db.document_put("unrelated", document("other", "later"))
        .await
        .unwrap();
    let declarations = db
        .fts_state
        .manager
        .lock_or_recover()
        .declaration_revisions();
    assert!(
        !crate::engine::fts::checkpoint::checkpoint_compatible(db.storage.as_ref(), &declarations)
            .await
            .unwrap()
    );
    db.shutdown().await;
    drop(db);

    let db = open(directory.path()).await;
    let restored = db.document_get("docs", "d").await.unwrap().unwrap();
    assert!(!restored.fields.contains_key("manual"));
    assert_eq!(
        db.sparse_search("docs", "manual", &[(9, 1.0)], 10)
            .await
            .unwrap(),
        vec![("d".into(), 6.0)]
    );
    db.shutdown().await;
}
