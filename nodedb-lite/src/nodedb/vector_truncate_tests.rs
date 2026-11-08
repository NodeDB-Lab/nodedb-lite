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
async fn resetting_retained_tombstones_rotates_backing_after_checkpoint_delete_error() {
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
    db.flush().await.unwrap();
    {
        let indices = db.vector_state.hnsw_indices.lock_or_recover();
        let index = indices.get(&key).unwrap();
        assert_eq!(index.len(), 1);
        assert!(index.is_deleted(0));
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

    storage
        .reject_checkpoint_delete
        .store(true, Ordering::SeqCst);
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
    assert!(error.to_string().contains("checkpoint delete error"));
    assert_eq!(
        storage
            .get(Namespace::Vector, &key.checkpoint_key().unwrap())
            .await
            .unwrap(),
        old_head
    );
    let reset = db
        .vector_state
        .index_configs
        .lock_or_recover()
        .get(&key)
        .cloned()
        .unwrap();
    assert_eq!(reset.incarnation, previous.incarnation);
    assert_eq!(reset.revision, previous.revision);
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

    db.flush().await.unwrap();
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
    let db = NodeDbLite::open_with_config(storage, config).await.unwrap();
    let hits = db
        .vector_search("kept", &[7.0, 8.0], 10, None, None)
        .await
        .unwrap();
    assert_eq!(hits.len(), 1);
    assert_eq!(hits[0].id, "new");
    db.shutdown().await;
}
