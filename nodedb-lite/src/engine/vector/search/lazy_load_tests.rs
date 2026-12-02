// SPDX-License-Identifier: Apache-2.0

use super::ensure_index_loaded;
use crate::engine::vector::{
    HnswIndex, HnswParams, VectorIndexKey, VectorState, durable::StoredVectorConfig, test_support,
};
use crate::query::engine::{test_governor, test_scoped_memory};
use crate::storage::pagedb_storage::PagedbStorageMem;
use crate::{error::LiteError, nodedb::LockExt, storage::engine::StorageEngine};
use nodedb_types::Namespace;
use std::sync::Arc;

fn test_memory() -> nodedb_mem::ScopedMemory {
    test_scoped_memory(&test_governor(), nodedb_mem::EngineId::Vector)
}

async fn state() -> Arc<VectorState<PagedbStorageMem>> {
    let storage = Arc::new(PagedbStorageMem::open_in_memory().await.unwrap());
    Arc::new(VectorState::new(storage, 64, test_memory()))
}

#[tokio::test]
async fn an_orphan_checkpoint_remains_inactive() {
    let state = state().await;
    let key = VectorIndexKey::new("orphan", "");
    {
        let mut resident =
            crate::engine::vector::resident::lock_resident_or_create(&state, &key, 3)
                .await
                .unwrap();
        resident.index().insert(vec![1.0, 2.0, 3.0]).unwrap();
    }
    test_support::configure_graph(&state, &key);
    test_support::persist_graph(&state, &key).await;
    state
        .storage
        .delete(Namespace::Vector, &key.config_key().unwrap())
        .await
        .unwrap();
    state.hnsw_indices.lock_or_recover().remove(&key);
    state.index_configs.lock_or_recover().remove(&key);
    state.graph_revisions.lock_or_recover().remove(&key);
    let before = state
        .storage
        .scan_prefix(Namespace::Vector, b"")
        .await
        .unwrap();

    for _ in 0..2 {
        ensure_index_loaded(&state, &key).await.unwrap();
        assert!(!state.hnsw_indices.lock_or_recover().contains_key(&key));
        assert!(!state.unloadable.lock_or_recover().contains(&key));
    }
    assert_eq!(
        state
            .storage
            .scan_prefix(Namespace::Vector, b"")
            .await
            .unwrap(),
        before
    );
}

#[tokio::test]
async fn an_active_index_rebuilds_corrupt_cache_with_its_saved_parameters() {
    let state = state().await;
    let key = VectorIndexKey::new("active", "");
    let params = HnswParams {
        m: 12,
        m0: 24,
        ..Default::default()
    };
    let config = StoredVectorConfig::new(3, params, None).unwrap();
    let bad_graph = crate::storage::engine::WriteOp::Put {
        ns: Namespace::Vector,
        key: key.checkpoint_key().unwrap(),
        value: crate::storage::checksum::wrap(b"invalid graph envelope"),
    };
    state
        .storage
        .batch_write(&[
            config.put_op(&key).unwrap(),
            crate::engine::vector::durable::put_op(&key, "a", &[1.0, 2.0, 3.0]).unwrap(),
            bad_graph,
        ])
        .await
        .unwrap();
    let before = state
        .storage
        .scan_prefix(Namespace::Vector, b"")
        .await
        .unwrap();

    ensure_index_loaded(&state, &key).await.unwrap();
    {
        let indices = state.hnsw_indices.lock_or_recover();
        let index = indices.get(&key).unwrap();
        assert_eq!(index.len(), 1);
        assert_eq!(index.dim(), 3);
        assert_eq!(index.params().m, 12);
        assert_eq!(index.params().m0, 24);
    }
    assert_eq!(
        state.vector_id_map.lock_or_recover().doc_id(&key, 0),
        Some("a")
    );
    assert_eq!(
        state
            .storage
            .scan_prefix(Namespace::Vector, b"")
            .await
            .unwrap(),
        before
    );
}

#[tokio::test]
async fn corrupt_primary_rows_preserve_evidence_and_publish_no_index() {
    let state = state().await;
    let key = VectorIndexKey::new("invalid", "");
    let config = StoredVectorConfig::new(3, Default::default(), None).unwrap();
    let mut row = crate::engine::vector::durable::put_op(&key, "a", &[1.0, 2.0, 3.0]).unwrap();
    if let crate::storage::engine::WriteOp::Put { value, .. } = &mut row {
        value.pop();
    }
    state
        .storage
        .batch_write(&[config.put_op(&key).unwrap(), row])
        .await
        .unwrap();
    let before = state
        .storage
        .scan_prefix(Namespace::Vector, b"")
        .await
        .unwrap();

    let error = ensure_index_loaded(&state, &key).await.unwrap_err();
    assert!(matches!(error, LiteError::Corrupted { .. }), "{error}");
    assert!(!state.hnsw_indices.lock_or_recover().contains_key(&key));
    assert_eq!(
        state
            .storage
            .scan_prefix(Namespace::Vector, b"")
            .await
            .unwrap(),
        before
    );
}

#[tokio::test]
async fn a_resident_index_stays_usable_with_a_stale_unloadable_marker() {
    let state = state().await;
    let key = VectorIndexKey::new("late", "");
    state.unloadable.lock_or_recover().insert(key.clone());
    {
        let mut index = HnswIndex::new(3, Default::default());
        index.insert(vec![1.0, 2.0, 3.0]).unwrap();
        state
            .hnsw_indices
            .lock_or_recover()
            .insert(key.clone(), index);
    }
    test_support::configure_graph(&state, &key);
    test_support::persist_graph(&state, &key).await;

    ensure_index_loaded(&state, &key).await.unwrap();
    assert_eq!(
        state
            .hnsw_indices
            .lock_or_recover()
            .get(&key)
            .map(HnswIndex::len),
        Some(1)
    );
}
