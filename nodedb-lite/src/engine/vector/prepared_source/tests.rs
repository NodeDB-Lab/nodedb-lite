// SPDX-License-Identifier: Apache-2.0
use super::*;
use crate::{
    engine::vector::{VectorIndexKey, VectorState},
    nodedb::LockExt,
    query::engine::{test_governor, test_scoped_memory},
    storage::{
        engine::StorageEngine, pagedb_storage::PagedbStorageMem, publish_hook::UNNUMBERED_COMMIT,
        publish_notes::test_events::count_warnings, source_commit::PreparedSourcePublication,
    },
};
use nodedb_types::{
    Namespace, VectorQuantization, collection_config::VectorPrimaryConfig,
    vector_dtype::VectorStorageDtype,
};
use std::sync::Arc;

async fn state() -> Arc<VectorState<PagedbStorageMem>> {
    Arc::new(VectorState::new(
        Arc::new(PagedbStorageMem::open_in_memory().await.unwrap()),
        64,
        test_scoped_memory(&test_governor(), nodedb_mem::EngineId::Vector),
    ))
}
fn put(doc: &str, vector: &[f32], ordinal: i64) -> VectorSourceMutation {
    VectorSourceMutation::Upsert {
        document_id: doc.into(),
        vector: vector.to_vec(),
        ordinal,
    }
}
async fn commit(
    prepared: &mut PreparedVectorSource<PagedbStorageMem>,
    state: &VectorState<PagedbStorageMem>,
) {
    state
        .storage
        .batch_write(&prepared.take_writes())
        .await
        .unwrap();
}

#[tokio::test]
async fn repeated_mutations_keep_ordered_bindings_and_spans() {
    let state = state().await;
    let key = VectorIndexKey::new("vectors", "");
    let lease = state.prepare_source_lease().await;
    let mut prepared = PreparedVectorSource::prepare(
        state.clone(),
        lease,
        key.clone(),
        vec![
            put("a", &[1.0, 2.0], 10),
            put("b", &[3.0, 4.0], 11),
            put("a", &[5.0, 6.0], 12),
            VectorSourceMutation::Delete {
                document_id: "a".into(),
                ordinal: 13,
            },
            put("a", &[7.0, 8.0], 14),
        ],
        None,
    )
    .await
    .unwrap();
    assert!(state.hnsw_indices.lock_or_recover().is_empty());
    assert_eq!(prepared.stamp().revision, 1);
    commit(&mut prepared, &state).await;
    prepared.expose(UNNUMBERED_COMMIT).handle();
    let indices = state.hnsw_indices.lock_or_recover();
    let graph = indices.get(&key).unwrap();
    assert_eq!(graph.len(), 4);
    assert!(graph.is_deleted(0) && graph.is_deleted(2));
    assert!(!graph.is_deleted(1) && !graph.is_deleted(3));
    assert_eq!(
        state.vector_id_map.lock_or_recover().node(&key, "a"),
        Some(3)
    );
    assert_eq!(
        state
            .node_spans
            .lock_or_recover()
            .index(&key)
            .unwrap()
            .ended_doc(2),
        Some("a")
    );
    assert!(state.preparation.try_lock().is_ok());
}

/// A graph that refuses a committed write is discarded under the gate. Its log waits in the notes.
#[tokio::test]
async fn failed_graph_update_discards_the_graph_and_logs_after_the_commit() {
    let state = state().await;
    let key = VectorIndexKey::new("vectors", "");
    let mut prepared = PreparedVectorSource::prepare(
        state.clone(),
        state.prepare_source_lease().await,
        key.clone(),
        vec![put("a", &[1.0, 2.0], 10)],
        None,
    )
    .await
    .unwrap();
    commit(&mut prepared, &state).await;
    // A live graph of another dimension refuses the committed vector.
    state.hnsw_indices.lock_or_recover().insert(
        key.clone(),
        crate::engine::vector::HnswIndex::new(3, crate::engine::vector::HnswParams::default()),
    );
    let (notes, under_gate) = count_warnings(|| prepared.expose(UNNUMBERED_COMMIT));
    assert_eq!(under_gate, 0, "expose logs nothing under the gate");
    assert!(!state.hnsw_indices.lock_or_recover().contains_key(&key));
    assert!(
        state
            .vector_id_map
            .lock_or_recover()
            .node(&key, "a")
            .is_none()
    );
    assert!(
        state.preparation.try_lock().is_err(),
        "the lease drops after the gate"
    );
    let ((), after_gate) = count_warnings(|| notes.handle());
    assert_eq!(after_gate, 1);
    assert!(state.preparation.try_lock().is_ok());
}

#[tokio::test]
async fn evicted_quantized_graph_preserves_nodes_and_exact_source_rows() {
    let state = state().await;
    let key = VectorIndexKey::new("vectors", "embedding");
    let primary = VectorPrimaryConfig {
        dim: 2,
        storage_dtype: VectorStorageDtype::BF16,
        quantization: VectorQuantization::Sq8,
        ..Default::default()
    };
    let exact = vec![1.0001, 2.0002];
    let mut first = PreparedVectorSource::prepare(
        state.clone(),
        state.prepare_source_lease().await,
        key.clone(),
        vec![put("a", &exact, 10), put("b", &[3.0, 4.0], 11)],
        Some(primary),
    )
    .await
    .unwrap();
    commit(&mut first, &state).await;
    first.expose(UNNUMBERED_COMMIT).handle();
    state.hnsw_indices.lock_or_recover().remove(&key);
    state.evicted.lock_or_recover().insert(key.clone());
    let mut next = PreparedVectorSource::prepare(
        state.clone(),
        state.prepare_source_lease().await,
        key.clone(),
        vec![put("a", &[5.0, 6.0], 20)],
        None,
    )
    .await
    .unwrap();
    let stamp = next.stamp().clone();
    commit(&mut next, &state).await;
    next.expose(UNNUMBERED_COMMIT).handle();
    // The evicted graph reloads with its nodes: `a` leaves node 0 for node 2.
    {
        let indices = state.hnsw_indices.lock_or_recover();
        let graph = indices.get(&key).unwrap();
        assert!(graph.is_deleted(0) && !graph.is_deleted(2));
    }
    assert_eq!(
        state.vector_id_map.lock_or_recover().node(&key, "a"),
        Some(2)
    );
    assert_eq!(
        state.vector_id_map.lock_or_recover().node(&key, "b"),
        Some(1)
    );
    assert_eq!(
        state.sidecar_revisions.lock_or_recover().get(&key),
        Some(&stamp)
    );
    assert_eq!(
        state.graph_revisions.lock_or_recover().get(&key),
        Some(&stamp)
    );
    let raw = crate::engine::vector::durable::layout::key(&key, "a").unwrap();
    assert_eq!(
        crate::engine::vector::durable::rows::decode(
            &state
                .storage
                .get(Namespace::Vector, &raw)
                .await
                .unwrap()
                .unwrap()
        ),
        Some(vec![5.0, 6.0])
    );
}

#[tokio::test]
async fn codec_error_and_foreign_lease_preserve_live_state() {
    let state = state().await;
    let other = self::state().await;
    let key = VectorIndexKey::new("vectors", "");
    let foreign = other.prepare_source_lease().await;
    assert!(
        PreparedVectorSource::prepare(
            state.clone(),
            foreign,
            key.clone(),
            vec![put("a", &[1.0, 2.0, 3.0], 1)],
            None
        )
        .await
        .is_err()
    );
    let primary = VectorPrimaryConfig {
        dim: 3,
        quantization: VectorQuantization::Pq,
        ..Default::default()
    };
    assert!(
        PreparedVectorSource::prepare(
            state.clone(),
            state.prepare_source_lease().await,
            key.clone(),
            vec![put("a", &[1.0, 2.0, 3.0], 1)],
            Some(primary)
        )
        .await
        .is_err()
    );
    assert!(state.hnsw_indices.lock_or_recover().is_empty());
    assert!(state.index_configs.lock_or_recover().is_empty());
    assert!(state.preparation.try_lock().is_ok());
    assert!(
        state
            .storage
            .get(Namespace::Vector, &key.config_key().unwrap())
            .await
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn discarded_candidate_releases_lease_and_reserved_memory() {
    let state = state().await;
    let key = VectorIndexKey::new("vectors", "");
    let prepared = PreparedVectorSource::prepare(
        state.clone(),
        state.prepare_source_lease().await,
        key,
        vec![put("a", &[1.0, 2.0], 1)],
        None,
    )
    .await
    .unwrap();
    let retained = prepared.retain_lease();
    assert!(state.preparation.try_lock().is_err());
    drop(prepared);
    assert!(state.preparation.try_lock().is_err());
    drop(retained);
    assert!(state.preparation.try_lock().is_ok());
    assert!(state.prepared_memory.lock_or_recover().is_empty());
}

#[tokio::test]
async fn memory_denial_precedes_source_and_live_changes() {
    let governor = Arc::new(
        nodedb_mem::MemoryGovernor::new(nodedb_mem::GovernorConfig {
            global_ceiling: 1024 * nodedb_mem::EngineId::ALL.len(),
            engine_limits: nodedb_mem::EngineLimits::uniform(1024),
        })
        .unwrap(),
    );
    let state = Arc::new(VectorState::new(
        Arc::new(PagedbStorageMem::open_in_memory().await.unwrap()),
        64,
        test_scoped_memory(&governor, nodedb_mem::EngineId::Vector),
    ));
    let key = VectorIndexKey::new("vectors", "");
    let result = PreparedVectorSource::prepare(
        state.clone(),
        state.prepare_source_lease().await,
        key.clone(),
        vec![put("a", &[1.0, 2.0], 1)],
        None,
    )
    .await;
    assert!(matches!(
        result,
        Err(crate::error::LiteError::Backpressure { .. })
    ));
    assert!(state.hnsw_indices.lock_or_recover().is_empty());
    assert!(state.index_configs.lock_or_recover().is_empty());
    assert!(state.preparation.try_lock().is_ok());
    assert!(
        state
            .storage
            .get(Namespace::Vector, &key.config_key().unwrap())
            .await
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn empty_reset_clears_tombstones_without_advancing_the_statement_twice() {
    let state = state().await;
    let key = VectorIndexKey::new("vectors", "");
    let mut first = PreparedVectorSource::prepare(
        state.clone(),
        state.prepare_source_lease().await,
        key.clone(),
        vec![put("a", &[1.0, 2.0], 1)],
        None,
    )
    .await
    .unwrap();
    commit(&mut first, &state).await;
    first.expose(UNNUMBERED_COMMIT).handle();
    let mut empty = PreparedVectorSource::prepare(
        state.clone(),
        state.prepare_source_lease().await,
        key.clone(),
        vec![VectorSourceMutation::Delete {
            document_id: "a".into(),
            ordinal: 2,
        }],
        None,
    )
    .await
    .unwrap();
    let stamp = empty.stamp().clone();
    empty.reset_empty().unwrap();
    assert_eq!(empty.stamp(), &stamp);
    assert_eq!(stamp.revision, 2);
    commit(&mut empty, &state).await;
    empty.expose(UNNUMBERED_COMMIT).handle();
    assert!(
        state
            .hnsw_indices
            .lock_or_recover()
            .get(&key)
            .unwrap()
            .is_empty()
    );
    assert!(state.node_spans.lock_or_recover().index(&key).is_none());
    assert!(state.vector_id_map.lock_or_recover().index(&key).is_none());
}

#[tokio::test]
async fn single_writes_grow_the_live_graph_in_place() {
    let state = state().await;
    let key = VectorIndexKey::new("vectors", "");
    let head = key.checkpoint_key().unwrap();
    let sidecar = key.sidecar_key().unwrap();
    crate::engine::vector::REBUILDS.with(|count| count.set(0));
    for n in 0..32u32 {
        let doc = format!("d{n}");
        let mut prepared = PreparedVectorSource::prepare(
            state.clone(),
            state.prepare_source_lease().await,
            key.clone(),
            vec![put(&doc, &[n as f32, 1.0], i64::from(n))],
            None,
        )
        .await
        .unwrap();
        let writes = prepared.take_writes();
        // One source row and one config: no graph checkpoint and no sidecar.
        assert_eq!(writes.len(), 2);
        assert!(writes.iter().all(|op| match op {
            crate::storage::engine::WriteOp::Put { key, .. }
            | crate::storage::engine::WriteOp::Delete { key, .. } =>
                key != &head && key != &sidecar,
        }));
        state.storage.batch_write(&writes).await.unwrap();
        prepared.expose(UNNUMBERED_COMMIT).handle();
        assert_eq!(
            state
                .hnsw_indices
                .lock_or_recover()
                .get(&key)
                .unwrap()
                .len(),
            n as usize + 1
        );
        assert_eq!(
            state.vector_id_map.lock_or_recover().node(&key, &doc),
            Some(n)
        );
        assert_eq!(
            state.graph_revisions.lock_or_recover().get(&key),
            state
                .index_configs
                .lock_or_recover()
                .get(&key)
                .map(|config| config.stamp())
                .as_ref()
        );
    }
    assert_eq!(
        crate::engine::vector::REBUILDS.with(std::cell::Cell::get),
        0,
        "a single write applies to the live graph and never rebuilds it"
    );
}
