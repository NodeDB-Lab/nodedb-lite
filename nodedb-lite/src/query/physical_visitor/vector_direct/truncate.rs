// SPDX-License-Identifier: Apache-2.0
//! Vector-primary `DirectTruncate`, and the index clear a document
//! `TRUNCATE` applies to every bucket its collection owns.
//!
//! A clear removes every durable vector of each bucket and restarts its graph
//! empty under the same dimension and params. The removals and each advanced
//! index config commit in one storage batch. The old graph checkpoint stays
//! until the next flush. Its stamp trails the committed config, so a reopen
//! before that flush rebuilds the bucket from its source rows, which are gone.
//! The collection's config stays registered.

use crate::engine::vector::VectorIndexKey;
use std::sync::Arc;

#[cfg(not(target_arch = "wasm32"))]
use crate::engine::fts::coordinator::TextMutationPermit;
use crate::engine::fts::ordinal_admission::OrdinalAdmission;
use crate::engine::vector::VectorState;
use crate::engine::vector::prepared_source::{
    PreparedVectorGroup, VectorSourceMutation, index_configured,
};
use crate::error::LiteError;
use crate::nodedb::LockExt;
#[cfg(any(test, not(target_arch = "wasm32")))]
use crate::query::engine::LiteQueryEngine;
use crate::runtime::next_system_ordinal;
use crate::storage::engine::StorageEngine;

#[cfg(test)]
use super::super::adapter::LitePhysicalFut;
#[cfg(test)]
use super::common::read_all_rows;

/// Remove every row of the collection's primary index and reset the bucket.
#[cfg(test)]
pub(in crate::query::physical_visitor) fn vector_direct_truncate<'a, S>(
    engine: &'a LiteQueryEngine<S>,
    collection: String,
    field: String,
) -> LitePhysicalFut<'a>
where
    S: StorageEngine + 'a,
{
    vector_direct_truncate_coordinated(engine, None, collection, field)
}

#[cfg(test)]
pub(in crate::query::physical_visitor) fn vector_direct_truncate_coordinated<'a, S>(
    engine: &'a LiteQueryEngine<S>,
    permit: Option<&'a crate::engine::fts::coordinator::TextMutationPermit>,
    collection: String,
    field: String,
) -> LitePhysicalFut<'a>
where
    S: StorageEngine + 'a,
{
    super::mutate::vector_direct_mutation(
        engine,
        permit,
        collection,
        field,
        super::statement::VectorStatement::Truncate,
        crate::query::document_ops::unit::DocumentWriteOptions::local("TRUNCATE"),
    )
}

/// Stage into `group` the reset of every vector bucket `collection` owns.
///
/// A bucket is live, evicted, configured, or holds durable rows. Each bucket's
/// durable rows are keyed by that bucket alone, so a named bucket that is not
/// in memory is found through its rows. Each configured bucket removes every
/// durable vector and restarts its graph empty under the same dimension and
/// params. Its config stays registered.
pub(crate) async fn stage_collection_clear<S: StorageEngine>(
    group: &mut PreparedVectorGroup<S>,
    admission: OrdinalAdmission<'_>,
    vector_state: &Arc<VectorState<S>>,
    collection: &str,
) -> Result<(), LiteError> {
    for key in configured_buckets(vector_state, collection).await? {
        let ordinal = next_system_ordinal(admission);
        let mutations =
            crate::engine::vector::durable::load_collection(&*vector_state.storage, &key)
                .await?
                .into_iter()
                .map(|(document_id, _)| VectorSourceMutation::Delete {
                    document_id,
                    ordinal,
                })
                .collect();
        group.push(key, mutations, true).await?;
    }
    Ok(())
}

/// Every configured vector bucket `collection` owns, in key order.
///
/// A bucket is live, evicted, configured, or holds durable rows. A bucket
/// that was never configured holds no source row and no graph.
pub(crate) async fn configured_buckets<S: StorageEngine>(
    vector_state: &Arc<VectorState<S>>,
    collection: &str,
) -> Result<Vec<VectorIndexKey>, LiteError> {
    let owned = |key: &VectorIndexKey| key.collection() == collection;
    let mut keys = vec![VectorIndexKey::new(collection, "")];
    {
        let indices = vector_state.hnsw_indices.lock_or_recover();
        keys.extend(indices.keys().filter(|k| owned(k)).cloned());
        let evicted = vector_state.evicted.lock_or_recover();
        keys.extend(evicted.iter().filter(|k| owned(k)).cloned());
    }
    {
        let configs = vector_state.index_configs.lock_or_recover();
        keys.extend(configs.keys().filter(|k| owned(k)).cloned());
        let primary = vector_state.per_index_config.lock_or_recover();
        keys.extend(primary.keys().filter(|k| owned(k)).cloned());
    }
    let durable = crate::engine::vector::durable::list_collections(&*vector_state.storage).await?;
    keys.extend(durable.into_iter().filter(|k| owned(k)));
    keys.sort();
    keys.dedup();
    let mut configured = Vec::with_capacity(keys.len());
    for key in keys {
        if index_configured(vector_state, &key).await? {
            configured.push(key);
        }
    }
    Ok(configured)
}

/// Clear every vector bucket `collection` owns in one storage batch, as
/// [`stage_collection_clear`] stages it under `permit`, for a caller whose rows commit elsewhere.
#[cfg(not(target_arch = "wasm32"))]
pub(crate) async fn clear_collection_indexes<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    permit: &TextMutationPermit,
    collection: &str,
) -> Result<(), LiteError> {
    let mut group = PreparedVectorGroup::begin(&engine.vector_state).await;
    stage_collection_clear(
        &mut group,
        permit.ordinal_admission(),
        &engine.vector_state,
        collection,
    )
    .await?;
    group
        .commit(Arc::clone(&engine.fts_state.commits), permit)
        .await
}

#[cfg(test)]
mod tests {
    use nodedb_physical::physical_plan::VectorDirectWriteIntent;
    use nodedb_types::{Surrogate, VectorQuantization, VectorStorageDtype};

    use super::super::write::{DirectWriteArgs, vector_direct_write};
    use super::*;
    use crate::PagedbStorageMem;
    use crate::query::engine::test_engine;

    const COLLECTION: &str = "vp";
    const FIELD: &str = "vec";

    async fn insert(engine: &LiteQueryEngine<PagedbStorageMem>, id: &str, vector: Vec<f32>) {
        vector_direct_write(
            engine,
            DirectWriteArgs {
                collection: COLLECTION.to_string(),
                field: FIELD.to_string(),
                surrogate: Surrogate::ZERO,
                pk_bytes: id.as_bytes().to_vec(),
                vector,
                payload: Vec::new(),
                quantization: VectorQuantization::None,
                storage_dtype: VectorStorageDtype::F32,
                intent: VectorDirectWriteIntent::Insert,
                on_conflict_updates: Vec::new(),
            },
        )
        .expect("lower")
        .await
        .expect("insert");
    }

    fn live_nodes(engine: &LiteQueryEngine<PagedbStorageMem>) -> usize {
        let indices = engine.vector_state.hnsw_indices.lock_or_recover();
        indices
            .get(&VectorIndexKey::new(COLLECTION, FIELD))
            .map(|idx| idx.live_count())
            .unwrap_or(0)
    }

    #[tokio::test]
    async fn truncate_removes_rows_durable_vectors_and_resets_the_index() {
        let engine = test_engine().await;
        for (i, id) in ["a", "b", "c"].iter().enumerate() {
            insert(&engine, id, vec![i as f32, 1.0]).await;
        }
        assert_eq!(live_nodes(&engine), 3);
        let key = VectorIndexKey::new(COLLECTION, FIELD);

        let r = vector_direct_truncate(&engine, COLLECTION.into(), FIELD.into())
            .await
            .expect("truncate");
        assert_eq!(r.rows_affected, 0);
        assert_eq!(r.command.as_deref(), Some("TRUNCATE"));
        assert_eq!(live_nodes(&engine), 0);
        {
            let indices = engine.vector_state.hnsw_indices.lock_or_recover();
            let idx = indices.get(&key).expect("bucket stays registered");
            assert_eq!(idx.len(), 0, "tombstones are gone, not just hidden");
            assert_eq!(idx.dim(), 2, "dimension is kept");
        }
        assert!(read_all_rows(&engine.crdt, COLLECTION).is_empty());
        let durable =
            crate::engine::vector::durable::load_collection(&*engine.vector_state.storage, &key)
                .await
                .expect("load");
        assert!(durable.is_empty(), "durable vectors are removed");
        assert!(
            engine
                .vector_state
                .vector_id_map
                .lock_or_recover()
                .index(&key)
                .is_none()
        );

        insert(&engine, "d", vec![9.0, 9.0]).await;
        assert_eq!(live_nodes(&engine), 1);
        assert_eq!(read_all_rows(&engine.crdt, COLLECTION).len(), 1);
    }

    /// Commit one vector source row and apply it to the live graph.
    async fn seed(
        engine: &LiteQueryEngine<PagedbStorageMem>,
        key: VectorIndexKey,
        id: &str,
        vector: &[f32],
    ) {
        let permit = engine.fts_state.admit_exclusive().await.expect("admit");
        let mut group = PreparedVectorGroup::begin(&engine.vector_state).await;
        let mutation = VectorSourceMutation::Upsert {
            document_id: id.into(),
            vector: vector.to_vec(),
            ordinal: next_system_ordinal(permit.ordinal_admission()),
        };
        group
            .push(key, vec![mutation], false)
            .await
            .expect("prepare");
        group
            .commit(Arc::clone(&engine.fts_state.commits), &permit)
            .await
            .expect("commit");
    }

    #[tokio::test]
    async fn clear_collection_indexes_covers_base_and_named_buckets_only() {
        let engine = test_engine().await;
        let state = &engine.vector_state;
        seed(&engine, VectorIndexKey::new("docs", ""), "a", &[1.0, 0.0]).await;
        seed(
            &engine,
            VectorIndexKey::new("docs", "emb"),
            "a",
            &[0.0, 1.0],
        )
        .await;
        seed(&engine, VectorIndexKey::new("docs2", ""), "z", &[1.0, 1.0]).await;
        seed(
            &engine,
            VectorIndexKey::new("docs:emb", ""),
            "neighbor",
            &[1.0, 1.0],
        )
        .await;

        let permit = engine.fts_state.admit_exclusive().await.expect("admit");
        clear_collection_indexes(&engine, &permit, "docs")
            .await
            .expect("clear");
        drop(permit);

        {
            let indices = state.hnsw_indices.lock_or_recover();
            assert_eq!(
                indices
                    .get(&VectorIndexKey::new("docs", ""))
                    .map(|i| i.live_count()),
                Some(0)
            );
            assert_eq!(
                indices
                    .get(&VectorIndexKey::new("docs", "emb"))
                    .map(|i| i.live_count()),
                Some(0)
            );
            assert_eq!(
                indices
                    .get(&VectorIndexKey::new("docs2", ""))
                    .map(|i| i.live_count()),
                Some(1),
                "a collection sharing the prefix is untouched"
            );
            assert_eq!(
                indices
                    .get(&VectorIndexKey::new("docs:emb", ""))
                    .map(|i| i.live_count()),
                Some(1),
                "the colon collection is untouched"
            );
        }
        let durable = crate::engine::vector::durable::list_collections(&*state.storage)
            .await
            .expect("list");
        assert_eq!(
            durable,
            vec![
                VectorIndexKey::new("docs2", ""),
                VectorIndexKey::new("docs:emb", "")
            ]
        );
    }

    #[tokio::test]
    async fn truncate_of_an_empty_collection_is_the_bare_tag() {
        let engine = test_engine().await;
        let r = vector_direct_truncate(&engine, COLLECTION.into(), FIELD.into())
            .await
            .expect("truncate");
        assert_eq!(r.command.as_deref(), Some("TRUNCATE"));
        assert_eq!(live_nodes(&engine), 0);
    }
}
