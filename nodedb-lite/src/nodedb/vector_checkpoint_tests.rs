// SPDX-License-Identifier: Apache-2.0

use super::vector_checkpoint_storage::ControlledStorage;
use crate::{
    LiteConfig, NodeDbLite, engine::vector::VectorIndexKey, nodedb::LockExt,
    query::physical_visitor::LiteDataPlaneVisitor, storage::engine::StorageEngine,
};
use nodedb_client::NodeDb;
use nodedb_physical::{PhysicalTaskVisitor, physical_plan::VectorOp};
use nodedb_types::{DatabaseId, Namespace, QualifiedCollection};
use std::sync::atomic::Ordering;

fn config() -> LiteConfig {
    LiteConfig {
        auto_flush_ms: 0,
        sync_enabled: false,
        ..LiteConfig::default()
    }
}

async fn open(storage: &ControlledStorage) -> std::sync::Arc<NodeDbLite<ControlledStorage>> {
    NodeDbLite::open_with_config(storage.clone(), config())
        .await
        .unwrap()
}

async fn set_params(
    db: &NodeDbLite<ControlledStorage>,
    dim: usize,
    metric: &str,
) -> Result<(), crate::error::LiteError> {
    let op = VectorOp::SetParams {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "a:b"),
        field_name: "文\0".into(),
        dim,
        m: 8,
        ef_construction: 64,
        metric: metric.into(),
        index_type: "hnsw".into(),
        pq_m: 8,
        ivf_cells: 256,
        ivf_nprobe: 16,
    };
    LiteDataPlaneVisitor::new(&db.query_engine)
        .vector(&op)?
        .await?;
    Ok(())
}

fn key() -> VectorIndexKey {
    VectorIndexKey::new("a:b", "文\0")
}

fn resident_vector(db: &NodeDbLite<ControlledStorage>) -> Vec<f32> {
    let indices = db.vector_state.hnsw_indices.lock_or_recover();
    let ids = db.vector_state.vector_id_map.lock_or_recover();
    let node = ids.index(&key()).unwrap().node("doc").unwrap();
    indices
        .get(&key())
        .unwrap()
        .get_vector_or_backing(node)
        .unwrap()
        .into_owned()
}

#[tokio::test]
async fn backing_and_checkpoint_errors_keep_residency_and_current_vectors() {
    let storage = ControlledStorage::new().await;
    let db = open(&storage).await;
    set_params(&db, 2, "l2").await.unwrap();
    db.vector_insert_field("a:b", "文\0", "doc", &[1.0, 0.0], None)
        .await
        .unwrap();
    db.flush().await.unwrap();
    let old_checkpoint = storage
        .get(Namespace::Vector, &key().checkpoint_key().unwrap())
        .await
        .unwrap();
    drop(db);

    let db = open(&storage).await;
    db.vector_insert_field("a:b", "文\0", "doc", &[0.0, 1.0], None)
        .await
        .unwrap();
    drop(db);
    let db = open(&storage).await;
    assert_eq!(
        db.vector_state
            .hnsw_indices
            .lock_or_recover()
            .get(&key())
            .unwrap()
            .len(),
        1
    );
    assert_eq!(resident_vector(&db), vec![0.0, 1.0]);

    storage.reject_backing.store(true, Ordering::SeqCst);
    let error = db.evict_collections(1).await.unwrap_err();
    assert!(error.to_string().contains("backing write error"));
    assert_eq!(resident_vector(&db), vec![0.0, 1.0]);
    assert!(!db.vector_state.evicted.lock_or_recover().contains(&key()));
    assert_eq!(
        storage
            .get(Namespace::Vector, &key().checkpoint_key().unwrap())
            .await
            .unwrap(),
        old_checkpoint
    );

    storage.reject_graph.store(true, Ordering::SeqCst);
    assert!(
        db.evict_collections(1)
            .await
            .unwrap_err()
            .to_string()
            .contains("checkpoint write error")
    );
    assert_eq!(resident_vector(&db), vec![0.0, 1.0]);
    assert_eq!(
        storage
            .get(Namespace::Vector, &key().checkpoint_key().unwrap())
            .await
            .unwrap(),
        old_checkpoint
    );
    drop(db);

    let db = open(&storage).await;
    assert_eq!(resident_vector(&db), vec![0.0, 1.0]);
    assert_eq!(db.evict_collections(1).await.unwrap(), 1);
    let hits = db
        .vector_search_field("a:b", "文\0", &[0.0, 1.0], 1, None)
        .await
        .unwrap();
    assert_eq!(hits[0].id, "doc");
    assert_eq!(resident_vector(&db), vec![0.0, 1.0]);
    drop(db);
    let db = open(&storage).await;
    assert_eq!(resident_vector(&db), vec![0.0, 1.0]);
    db.shutdown().await;
}

#[tokio::test]
async fn reconfiguration_preserves_vectors_and_rejected_writes_preserve_prior_state() {
    let storage = ControlledStorage::new().await;
    let db = open(&storage).await;
    set_params(&db, 2, "l2").await.unwrap();
    db.vector_insert_field("a:b", "文\0", "doc", &[1.0, 2.0], None)
        .await
        .unwrap();
    db.vector_insert_field("a:b", "文\0", "doc", &[3.0, 4.0], None)
        .await
        .unwrap();
    let old_config = storage
        .get(Namespace::Vector, &key().config_key().unwrap())
        .await
        .unwrap();
    let old_node = db
        .vector_state
        .vector_id_map
        .lock_or_recover()
        .index(&key())
        .unwrap()
        .node("doc");
    storage.reject_config.store(true, Ordering::SeqCst);
    assert!(set_params(&db, 0, "manhattan").await.is_err());
    assert_eq!(
        storage
            .get(Namespace::Vector, &key().config_key().unwrap())
            .await
            .unwrap(),
        old_config
    );
    assert_eq!(resident_vector(&db), vec![3.0, 4.0]);
    assert_eq!(
        db.vector_state
            .hnsw_indices
            .lock_or_recover()
            .get(&key())
            .unwrap()
            .params()
            .metric,
        nodedb_types::vector_distance::DistanceMetric::L2
    );
    assert!(set_params(&db, 3, "manhattan").await.is_err());
    assert_eq!(resident_vector(&db), vec![3.0, 4.0]);
    set_params(&db, 0, "manhattan").await.unwrap();
    assert_eq!(
        db.vector_state
            .vector_id_map
            .lock_or_recover()
            .index(&key())
            .unwrap()
            .node("doc"),
        old_node
    );
    assert_eq!(resident_vector(&db), vec![3.0, 4.0]);
    drop(db);
    let db = open(&storage).await;
    let config = db
        .vector_state
        .index_configs
        .lock_or_recover()
        .get(&key())
        .cloned()
        .unwrap();
    assert_eq!(config.dim, 2);
    assert_eq!(
        config.params.metric,
        nodedb_types::vector_distance::DistanceMetric::Manhattan
    );
    assert_eq!(resident_vector(&db), vec![3.0, 4.0]);
    {
        let indices = db.vector_state.hnsw_indices.lock_or_recover();
        let graph = indices.get(&key()).unwrap();
        assert_eq!(graph.len(), 2);
        assert!(graph.is_deleted(0));
        assert_eq!(graph.materialize_vector(0).unwrap(), vec![1.0, 2.0]);
    }
    db.shutdown().await;
}

#[tokio::test]
async fn rejected_reconfiguration_keeps_an_evicted_index_evicted() {
    let storage = ControlledStorage::new().await;
    let db = open(&storage).await;
    set_params(&db, 2, "l2").await.unwrap();
    db.vector_insert_field("a:b", "文\0", "doc", &[3.0, 4.0], None)
        .await
        .unwrap();
    assert_eq!(db.evict_collections(1).await.unwrap(), 1);
    storage.reject_config.store(true, Ordering::SeqCst);
    assert!(set_params(&db, 0, "manhattan").await.is_err());
    assert!(db.vector_state.evicted.lock_or_recover().contains(&key()));
    assert!(
        !db.vector_state
            .hnsw_indices
            .lock_or_recover()
            .contains_key(&key())
    );
    let hits = db
        .vector_search_field("a:b", "文\0", &[3.0, 4.0], 1, None)
        .await
        .unwrap();
    assert_eq!(hits[0].id, "doc");
    assert_eq!(resident_vector(&db), vec![3.0, 4.0]);
    db.shutdown().await;
}

#[tokio::test]
async fn empty_and_pending_custom_indexes_reopen_with_declared_parameters() {
    for dim in [0, 2] {
        let storage = ControlledStorage::new().await;
        let db = open(&storage).await;
        set_params(&db, dim, "manhattan").await.unwrap();
        db.flush().await.unwrap();
        drop(db);
        let db = open(&storage).await;
        let saved = db
            .vector_state
            .index_configs
            .lock_or_recover()
            .get(&key())
            .cloned()
            .unwrap();
        assert_eq!(saved.dim, dim);
        assert_eq!(
            saved.params.metric,
            nodedb_types::vector_distance::DistanceMetric::Manhattan
        );
        storage.reject_config.store(true, Ordering::SeqCst);
        assert!(
            db.vector_insert_field("a:b", "文\0", "doc", &[3.0, 4.0], None)
                .await
                .is_err()
        );
        assert!(
            crate::engine::vector::durable::load_collection(&storage, &key())
                .await
                .unwrap()
                .is_empty()
        );
        assert_eq!(
            db.vector_state
                .index_configs
                .lock_or_recover()
                .get(&key())
                .unwrap()
                .dim,
            dim
        );
        db.vector_insert_field("a:b", "文\0", "doc", &[3.0, 4.0], None)
            .await
            .unwrap();
        drop(db);
        let db = open(&storage).await;
        assert_eq!(resident_vector(&db), vec![3.0, 4.0]);
        assert_eq!(
            db.vector_state
                .hnsw_indices
                .lock_or_recover()
                .get(&key())
                .unwrap()
                .params()
                .metric,
            nodedb_types::vector_distance::DistanceMetric::Manhattan
        );
        db.shutdown().await;
    }
}

#[tokio::test]
async fn stale_resident_reconfiguration_preserves_disk_and_memory() {
    let storage = ControlledStorage::new().await;
    let db = open(&storage).await;
    set_params(&db, 2, "l2").await.unwrap();
    db.vector_insert_field("a:b", "文\0", "doc", &[1.0, 0.0], None)
        .await
        .unwrap();
    let previous = db
        .vector_state
        .index_configs
        .lock_or_recover()
        .get(&key())
        .cloned()
        .unwrap();
    let previous_stamp = db
        .vector_state
        .graph_revisions
        .lock_or_recover()
        .get(&key())
        .cloned()
        .unwrap();
    let previous_spans = db.vector_state.node_spans.lock_or_recover().to_entries();
    let previous_ids = db.vector_state.vector_id_map.lock_or_recover().to_entries();
    let mut newer = previous.clone();
    newer.advance().unwrap();
    storage
        .batch_write(&[
            newer.put_op(&key()).unwrap(),
            crate::engine::vector::durable::put_op(&key(), "doc", &[0.0, 1.0]).unwrap(),
        ])
        .await
        .unwrap();
    let before = storage.scan_prefix(Namespace::Vector, b"").await.unwrap();

    let error = set_params(&db, 0, "manhattan").await.unwrap_err();
    assert!(error.to_string().contains("source revision"));
    assert_eq!(
        storage.scan_prefix(Namespace::Vector, b"").await.unwrap(),
        before
    );
    assert_eq!(resident_vector(&db), vec![1.0, 0.0]);
    assert_eq!(
        db.vector_state
            .index_configs
            .lock_or_recover()
            .get(&key())
            .unwrap()
            .stamp(),
        previous.stamp()
    );
    assert_eq!(
        db.vector_state
            .graph_revisions
            .lock_or_recover()
            .get(&key()),
        Some(&previous_stamp)
    );
    assert_eq!(
        db.vector_state.node_spans.lock_or_recover().to_entries(),
        previous_spans
    );
    assert_eq!(
        db.vector_state.vector_id_map.lock_or_recover().to_entries(),
        previous_ids
    );
    newer.clone().publish(&db.vector_state, &key());
    let error = set_params(&db, 0, "manhattan").await.unwrap_err();
    assert!(error.to_string().contains("trails its source config"));
    assert_eq!(
        storage.scan_prefix(Namespace::Vector, b"").await.unwrap(),
        before
    );
    assert_eq!(resident_vector(&db), vec![1.0, 0.0]);
    assert_eq!(
        db.vector_state
            .index_configs
            .lock_or_recover()
            .get(&key())
            .unwrap()
            .stamp(),
        newer.stamp()
    );
    assert_eq!(
        db.vector_state
            .graph_revisions
            .lock_or_recover()
            .get(&key()),
        Some(&previous_stamp)
    );
    assert_eq!(
        db.vector_state.node_spans.lock_or_recover().to_entries(),
        previous_spans
    );
    assert_eq!(
        db.vector_state.vector_id_map.lock_or_recover().to_entries(),
        previous_ids
    );
    drop(db);
}

#[tokio::test]
async fn private_recovery_reconfiguration_publishes_rebuilt_document_bindings() {
    use crate::storage::vector_segment_ext::VectorSegmentExt;
    let storage = ControlledStorage::new().await;
    let db = open(&storage).await;
    set_params(&db, 2, "l2").await.unwrap();
    for (id, vector) in [("b", [0.0, 1.0]), ("a", [1.0, 0.0])] {
        db.vector_insert_field("a:b", "文\0", id, &vector, None)
            .await
            .unwrap();
    }
    assert_eq!(
        db.vector_state
            .vector_id_map
            .lock_or_recover()
            .node(&key(), "b"),
        Some(0)
    );
    assert_eq!(db.evict_collections(1).await.unwrap(), 1);
    let saved = db
        .vector_state
        .index_configs
        .lock_or_recover()
        .get(&key())
        .cloned()
        .unwrap();
    let backing = crate::engine::vector::checkpoint::backing_name(&key(), &saved.stamp()).unwrap();
    storage.delete_vector_segment(&backing).await.unwrap();

    set_params(&db, 0, "manhattan").await.unwrap();
    for (id, vector) in [("a", [1.0, 0.0]), ("b", [0.0, 1.0])] {
        let hits = db
            .vector_search_field("a:b", "文\0", &vector, 1, None)
            .await
            .unwrap();
        assert_eq!(hits[0].id, id);
    }
    assert_eq!(
        db.vector_state
            .vector_id_map
            .lock_or_recover()
            .node(&key(), "a"),
        Some(0)
    );
    assert_eq!(
        db.vector_state
            .vector_id_map
            .lock_or_recover()
            .node(&key(), "b"),
        Some(1)
    );
    drop(db);

    let db = open(&storage).await;
    for (id, vector) in [("a", [1.0, 0.0]), ("b", [0.0, 1.0])] {
        let hits = db
            .vector_search_field("a:b", "文\0", &vector, 1, None)
            .await
            .unwrap();
        assert_eq!(hits[0].id, id);
    }
    db.shutdown().await;
}
