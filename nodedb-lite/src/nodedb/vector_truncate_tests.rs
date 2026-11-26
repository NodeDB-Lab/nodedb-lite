// SPDX-License-Identifier: Apache-2.0

use super::vector_checkpoint_storage::ControlledStorage;
use crate::{
    LiteConfig, NodeDbLite,
    engine::vector::{VectorIndexKey, checkpoint::backing_name},
    nodedb::LockExt,
    query::physical_visitor::LiteDataPlaneVisitor,
    storage::{engine::StorageEngine, vector_segment_ext::VectorSegmentExt},
};
use nodedb_client::NodeDb;
use nodedb_physical::{PhysicalTaskVisitor, physical_plan::VectorOp};
use nodedb_types::{DatabaseId, Namespace, QualifiedCollection};
use nodedb_vector::segment_backing::VectorSegmentBacking;
use std::sync::atomic::Ordering;

#[tokio::test]
async fn resetting_retained_tombstones_preserves_source_until_source_commit() {
    let storage = ControlledStorage::new().await;
    let config = LiteConfig {
        auto_flush_ms: 0,
        sync_enabled: false,
        ..LiteConfig::default()
    };
    let db = NodeDbLite::open_with_config(storage.clone(), config.clone())
        .await
        .unwrap();
    db.execute_sql("CREATE COLLECTION kept WITH (bitemporal=true)", &[])
        .await
        .unwrap();
    let key = VectorIndexKey::new("kept", "");
    db.vector_insert("kept", "old", &[2.0, 3.0], None)
        .await
        .unwrap();
    db.vector_delete("kept", "old").await.unwrap();
    db.vector_insert("kept", "live", &[5.0, 6.0], None)
        .await
        .unwrap();
    db.flush().await.unwrap();
    {
        let indices = db.vector_state.hnsw_indices.lock_or_recover();
        let index = indices.get(&key).unwrap();
        assert_eq!(index.len(), 2);
        assert!(index.is_deleted(0));
        assert!(!index.is_deleted(1));
    }
    let previous = db
        .vector_state
        .index_configs
        .lock_or_recover()
        .get(&key)
        .cloned()
        .unwrap();
    let old_backing = backing_name(&key, &previous.stamp()).unwrap();
    let old_head = storage
        .get(Namespace::Vector, &key.checkpoint_key().unwrap())
        .await
        .unwrap();
    assert_eq!(
        storage
            .open_vector_segment(&old_backing)
            .await
            .unwrap()
            .unwrap()
            .get_vector(0),
        Some([2.0, 3.0].as_slice())
    );

    let old_rows = storage.scan_prefix(Namespace::Vector, b"").await.unwrap();
    let old_receipt = storage
        .get(Namespace::Meta, b"source_commit_receipt")
        .await
        .unwrap();
    let old_bindings = db.vector_state.vector_id_map.lock_or_recover().to_entries();
    let old_spans = db.vector_state.node_spans.lock_or_recover().to_entries();
    assert_eq!(
        db.vector_state
            .vector_id_map
            .lock_or_recover()
            .node(&key, "live"),
        Some(1)
    );
    storage.reject_source_commit.store(true, Ordering::SeqCst);
    let op = VectorOp::DirectTruncate {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "kept"),
        field: String::new(),
        restart_identity: false,
    };
    let error = LiteDataPlaneVisitor::new(&db.query_engine)
        .vector(&op)
        .unwrap()
        .await
        .unwrap_err();
    assert!(error.to_string().contains("source commit write error"));
    assert!(
        !storage.reject_source_commit.load(Ordering::SeqCst),
        "the receipt-bearing source commit reaches the fault"
    );
    assert_eq!(
        storage.scan_prefix(Namespace::Vector, b"").await.unwrap(),
        old_rows
    );
    assert_eq!(
        storage
            .get(Namespace::Meta, b"source_commit_receipt")
            .await
            .unwrap(),
        old_receipt
    );
    assert_eq!(
        db.vector_state.vector_id_map.lock_or_recover().to_entries(),
        old_bindings
    );
    assert_eq!(
        db.vector_state.node_spans.lock_or_recover().to_entries(),
        old_spans
    );
    assert!(db.crdt.lock_or_recover().exists("kept", "live"));
    db.fts_state.commits.check_available().unwrap();
    assert_eq!(
        storage
            .get(Namespace::Vector, &key.checkpoint_key().unwrap())
            .await
            .unwrap(),
        old_head
    );
    let unchanged = db
        .vector_state
        .index_configs
        .lock_or_recover()
        .get(&key)
        .cloned()
        .unwrap();
    assert_eq!(unchanged.stamp(), previous.stamp());
    assert_eq!(backing_name(&key, &unchanged.stamp()).unwrap(), old_backing);
    {
        let indices = db.vector_state.hnsw_indices.lock_or_recover();
        let index = indices.get(&key).unwrap();
        assert_eq!(index.len(), 2);
        assert!(index.is_deleted(0));
        assert!(!index.is_deleted(1));
    }
    let result = LiteDataPlaneVisitor::new(&db.query_engine)
        .vector(&op)
        .unwrap()
        .await
        .unwrap();
    assert_eq!(result.command.as_deref(), Some("TRUNCATE"));
    let reset = db
        .vector_state
        .index_configs
        .lock_or_recover()
        .get(&key)
        .cloned()
        .unwrap();
    assert_eq!(reset.incarnation, previous.incarnation);
    assert_eq!(reset.revision, previous.revision + 1);
    assert_ne!(reset.graph_generation, previous.graph_generation);
    assert_ne!(backing_name(&key, &reset.stamp()).unwrap(), old_backing);
    assert_eq!(
        db.vector_state
            .hnsw_indices
            .lock_or_recover()
            .get(&key)
            .unwrap()
            .len(),
        0
    );
    assert!(
        db.vector_state
            .vector_id_map
            .lock_or_recover()
            .index(&key)
            .is_none()
    );
    assert!(
        db.vector_state
            .node_spans
            .lock_or_recover()
            .index(&key)
            .is_none()
    );
    assert!(!db.crdt.lock_or_recover().exists("kept", "live"));
    assert!(
        crate::engine::vector::durable::load_collection(&storage, &key)
            .await
            .unwrap()
            .is_empty()
    );
    let durable = crate::engine::vector::durable::load_config(&storage, &key)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(durable.stamp(), reset.stamp());
    // The graph checkpoint is derived state written at flush. Until then the
    // head keeps the old stamp, and a reopen rebuilds the graph from source rows.
    let checkpoint_key = key.checkpoint_key().unwrap();
    let head = storage
        .get(Namespace::Vector, &checkpoint_key)
        .await
        .unwrap();
    assert_eq!(head, old_head);
    let checkpoint =
        crate::engine::vector::checkpoint::decode_checkpoint(&checkpoint_key, &head.unwrap())
            .unwrap();
    assert_eq!(checkpoint.stamp, previous.stamp());

    assert_eq!(
        storage
            .open_vector_segment(&old_backing)
            .await
            .unwrap()
            .unwrap()
            .get_vector(0),
        Some([2.0, 3.0].as_slice())
    );
    drop(db);
    let db = NodeDbLite::open_with_config(storage.clone(), config.clone())
        .await
        .unwrap();
    // The reopen rebuilds the graph from source rows, so the graph takes a new
    // generation at the committed incarnation and revision.
    let reopened = db
        .vector_state
        .index_configs
        .lock_or_recover()
        .get(&key)
        .cloned()
        .unwrap();
    assert_eq!(reopened.incarnation, reset.incarnation);
    assert_eq!(reopened.revision, reset.revision);
    assert_ne!(reopened.graph_generation, reset.graph_generation);
    assert_eq!(
        db.vector_state
            .hnsw_indices
            .lock_or_recover()
            .get(&key)
            .unwrap()
            .len(),
        0
    );
    assert!(
        db.vector_state
            .vector_id_map
            .lock_or_recover()
            .index(&key)
            .is_none()
    );
    assert!(!db.crdt.lock_or_recover().exists("kept", "live"));
    assert!(
        db.vector_search("kept", &[2.0, 3.0], 10, None, None)
            .await
            .unwrap()
            .is_empty()
    );
    db.vector_insert("kept", "new", &[7.0, 8.0], None)
        .await
        .unwrap();
    db.flush().await.unwrap();
    // The flush commits a head at the new stamp. No head references the old
    // segment after that, so the flush retires it.
    assert!(
        storage
            .open_vector_segment(&old_backing)
            .await
            .unwrap()
            .is_none()
    );
    drop(db);
    let db = NodeDbLite::open_with_config(storage, config).await.unwrap();
    let hits = db
        .vector_search("kept", &[7.0, 8.0], 10, None, None)
        .await
        .unwrap();
    assert_eq!(hits.len(), 1);
    assert_eq!(hits[0].id, "new");
    db.shutdown().await;
}
