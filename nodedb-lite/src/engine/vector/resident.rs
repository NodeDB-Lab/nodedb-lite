// SPDX-License-Identifier: Apache-2.0

//! Resident access to HNSW indexes that eviction can drop from memory.
//!
//! Eviction writes an index's checkpoint to storage and removes it from
//! `hnsw_indices`. Every insert, search and delete reaches its index through
//! this module, which loads a stored index back before handing it out:
//!
//! - [`lock_resident`] locks the index map with the index loaded when storage
//!   holds one.
//! - [`lock_after_source_write`] locks it for a writer whose source write
//!   already loaded and checked the index, and creates an empty index only
//!   when neither memory nor storage holds one. Creating one over an evicted
//!   index would hide every vector it held.
//!
//! A load awaits storage, so eviction can run between the load and the lock.
//! The eviction mark (`VectorState::evicted`) catches that: an index absent
//! from memory and still marked is loaded again before the lock is returned.

use std::collections::HashMap;
use std::sync::{Arc, MutexGuard};

use nodedb_types::hnsw::HnswParams;
#[cfg(test)]
use nodedb_types::vector_dtype::VectorStorageDtype;

use crate::engine::vector::HnswIndex;
use crate::engine::vector::VectorState;
use crate::engine::vector::search::lazy_load::ensure_index_loaded;
use crate::error::LiteError;
use crate::nodedb::lock_ext::LockExt;
use crate::storage::engine::StorageEngine;

/// The locked index map.
pub(crate) type IndexMap<'a> =
    MutexGuard<'a, HashMap<crate::engine::vector::VectorIndexKey, HnswIndex>>;

/// Lock the index map with `index_key`'s index resident when memory or
/// storage holds one. Fails when reading the stored index fails.
pub(crate) async fn lock_resident<'a, S: StorageEngine>(
    state: &'a Arc<VectorState<S>>,
    index_key: &crate::engine::vector::VectorIndexKey,
) -> Result<IndexMap<'a>, LiteError> {
    loop {
        ensure_index_loaded(state, index_key).await?;
        let indices = state.hnsw_indices.lock_or_recover();
        if indices.contains_key(index_key) || !state.evicted.lock_or_recover().contains(index_key) {
            return Ok(indices);
        }
    }
}

/// The locked index map holding `key`'s index, loaded or created.
pub(crate) struct ResidentIndex<'a> {
    indices: IndexMap<'a>,
    key: crate::engine::vector::VectorIndexKey,
    dim: usize,
    params: HnswParams,
}

impl ResidentIndex<'_> {
    /// The index. It exists: it was loaded, or is created on first use.
    pub(crate) fn index(&mut self) -> &mut HnswIndex {
        get_or_create(&mut self.indices, &self.key, self.dim, &self.params)
    }
}

/// Lock the index map with `index_key`'s index loaded, or ready to be
/// created at `dim` with the storage dtype configured for `index_key`
/// (F32 when none is). An existing index keeps its own dimension and dtype.
/// Fails as [`lock_resident`] does. Writers lock through
/// [`lock_after_source_write`] once their source write commits; tests seed
/// indexes through this function.
#[cfg(test)]
pub(crate) async fn lock_resident_or_create<'a, S: StorageEngine>(
    state: &'a Arc<VectorState<S>>,
    index_key: &crate::engine::vector::VectorIndexKey,
    dim: usize,
) -> Result<ResidentIndex<'a>, LiteError> {
    let params = state
        .index_configs
        .lock_or_recover()
        .get(index_key)
        .map(|config| config.params.clone())
        .or_else(|| {
            state
                .per_index_config
                .lock_or_recover()
                .get(index_key)
                .map(crate::engine::vector::durable::params_for_primary)
        })
        .unwrap_or_default();
    let indices = lock_resident(state, index_key).await?;
    Ok(ResidentIndex {
        indices,
        key: index_key.clone(),
        dim,
        params,
    })
}

/// A source write already checked and loaded the prior index before committing.
pub(crate) async fn lock_after_source_write<'a, S: StorageEngine>(
    state: &'a Arc<VectorState<S>>,
    index_key: &crate::engine::vector::VectorIndexKey,
    dim: usize,
) -> Result<ResidentIndex<'a>, LiteError> {
    let params = state
        .index_configs
        .lock_or_recover()
        .get(index_key)
        .map(|config| config.params.clone())
        .or_else(|| {
            state
                .per_index_config
                .lock_or_recover()
                .get(index_key)
                .map(crate::engine::vector::durable::params_for_primary)
        })
        .unwrap_or_default();
    let evicted = state.evicted.lock_or_recover().contains(index_key);
    let indices = if evicted {
        lock_resident(state, index_key).await?
    } else {
        state.hnsw_indices.lock_or_recover()
    };
    Ok(ResidentIndex {
        indices,
        key: index_key.clone(),
        dim,
        params,
    })
}

/// Refuse vectors whose width differs from `index_key`'s index, loading a
/// stored index first, or from each other when there is no index.
///
/// Runs before an insert writes its durable rows, so a refused vector never
/// reaches storage.
pub(crate) async fn check_insert_widths<S: StorageEngine>(
    state: &Arc<VectorState<S>>,
    index_key: &crate::engine::vector::VectorIndexKey,
    widths: impl IntoIterator<Item = usize>,
) -> Result<(), LiteError> {
    let mut expected = lock_resident(state, index_key)
        .await?
        .get(index_key)
        .map(HnswIndex::dim);
    for got in widths {
        match expected {
            Some(dim) => nodedb_vector::error::check_dim(dim, got)?,
            None => expected = Some(got),
        }
    }
    Ok(())
}

/// Get or create the index for `index_key`. An existing index ignores `dim`
/// and `dtype`: both are fixed when the index is created.
fn get_or_create<'a>(
    indices: &'a mut HashMap<crate::engine::vector::VectorIndexKey, HnswIndex>,
    index_key: &crate::engine::vector::VectorIndexKey,
    dim: usize,
    params: &HnswParams,
) -> &'a mut HnswIndex {
    indices
        .entry(index_key.clone())
        .or_insert_with(|| HnswIndex::new(dim, params.clone()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::vector::{VectorIndexKey, test_support};
    use crate::query::engine::{test_governor, test_scoped_memory};
    use crate::storage::pagedb_storage::PagedbStorageMem;

    async fn state() -> Arc<VectorState<PagedbStorageMem>> {
        let storage = Arc::new(PagedbStorageMem::open_in_memory().await.unwrap());
        let memory = test_scoped_memory(&test_governor(), nodedb_mem::EngineId::Vector);
        Arc::new(VectorState::new(storage, 64, memory))
    }

    #[test]
    fn get_or_create_uses_the_dtype_only_at_creation() {
        let mut indices: HashMap<crate::engine::vector::VectorIndexKey, HnswIndex> = HashMap::new();
        let key = VectorIndexKey::new("col", "");
        get_or_create(
            &mut indices,
            &key,
            4,
            &HnswParams {
                dtype: VectorStorageDtype::BF16,
                ..Default::default()
            },
        );
        assert_eq!(
            indices.get(&key).map(|i| i.params().dtype),
            Some(VectorStorageDtype::BF16)
        );
        get_or_create(
            &mut indices,
            &key,
            4,
            &HnswParams {
                dtype: VectorStorageDtype::F32,
                ..Default::default()
            },
        );
        assert_eq!(
            indices.get(&key).map(|i| i.params().dtype),
            Some(VectorStorageDtype::BF16),
            "dtype is fixed at index-creation time"
        );
    }

    /// An index evicted to storage comes back on the next insert instead of
    /// being replaced by an empty one.
    #[tokio::test]
    async fn an_evicted_index_is_loaded_not_recreated() {
        let state = state().await;
        let key = VectorIndexKey::new("docs", "");
        {
            let mut resident = lock_resident_or_create(&state, &key, 3).await.unwrap();
            let index = resident.index();
            let node = u32::try_from(index.len()).unwrap();
            index.insert(vec![1.0, 0.0, 0.0]).unwrap();
            state.vector_id_map.lock_or_recover().bind(&key, "a", node);
        }
        test_support::configure_graph(&state, &key);
        let config = state
            .index_configs
            .lock_or_recover()
            .get(&key)
            .cloned()
            .unwrap();
        state
            .storage
            .batch_write(&[
                config.put_op(&key).unwrap(),
                crate::engine::vector::durable::put_op(&key, "a", &[1.0, 0.0, 0.0]).unwrap(),
            ])
            .await
            .unwrap();
        test_support::persist_graph(&state, &key).await;
        {
            let mut indices = state.hnsw_indices.lock_or_recover();
            state.evicted.lock_or_recover().insert(key.clone());
            indices.remove(&key);
        }

        let mut resident = lock_resident_or_create(&state, &key, 3).await.unwrap();
        assert_eq!(resident.index().len(), 1, "the evicted vector is back");
        assert!(!state.evicted.lock_or_recover().contains(&key));
    }

    /// With no index in memory or storage, an insert creates one.
    #[tokio::test]
    async fn a_new_collection_gets_an_empty_index() {
        let state = state().await;
        let mut resident = lock_resident_or_create(&state, &VectorIndexKey::new("fresh", ""), 2)
            .await
            .unwrap();
        assert_eq!(resident.index().dim(), 2);
        assert_eq!(resident.index().len(), 0);
    }
}
