// SPDX-License-Identifier: Apache-2.0
use super::super::history_writes::HistoryWrite;
use super::super::is_strict;
use super::super::unit::{StrictCommitLocks, StrictVectorWrites, commit_strict_unit};
use crate::engine::crdt::engine::CrdtUnitWrite;
use crate::engine::sparse_vector::clear::PreparedSparseClear;
use crate::engine::strict::prepared::PreparedStrictUnit;
#[cfg(feature = "vector")]
use crate::engine::vector::prepared_source::PreparedVectorGroup;
use crate::error::LiteError;
use crate::query::engine::LiteQueryEngine;
#[cfg(feature = "spatial")]
use crate::query::spatial_ops::writes::prepare_clear;
use crate::query::truncate::truncated;
use crate::storage::engine::StorageEngine;
use nodedb_types::result::QueryResult;
use std::sync::Arc;

/// Truncate: delete ALL documents in a collection, then the overlays they
/// fed: the FTS index, every sparse-vector posting of the collection with
/// its source rows, the R-tree entries, and every vector bucket of the
/// collection. Answers with the bare `TRUNCATE`
/// tag, never a row count.
pub async fn truncate<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    collection: &str,
) -> Result<QueryResult, LiteError> {
    truncate_coordinated(engine, None, collection).await
}

pub(crate) async fn truncate_coordinated<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    permit: Option<&crate::engine::fts::coordinator::TextMutationPermit>,
    collection: &str,
) -> Result<QueryResult, LiteError> {
    if let Some(permit) = permit {
        return truncate_admitted(engine, permit, collection).await;
    }
    let guard = engine.fts_state.admit_mutation().await?;
    let result = truncate_admitted(engine, guard.permit(), collection).await;
    guard.finish(result)
}

pub(crate) async fn truncate_admitted<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    permit: &crate::engine::fts::coordinator::TextMutationPermit,
    collection: &str,
) -> Result<QueryResult, LiteError> {
    #[cfg(feature = "fts")]
    crate::engine::fts::checkpoint::persist_checkpoint_incomplete(engine.storage.as_ref()).await?;
    if is_strict(engine, collection) {
        // Each deleted row takes its index entries, its derived text and, on a
        // bitemporal collection, its history end with it. Every vector bucket
        // of the collection resets in the same batch.
        let locks =
            StrictCommitLocks::acquire(engine, collection, StrictVectorWrites::Clear).await?;
        let mut source = PreparedStrictUnit::begin(
            Arc::clone(&engine.strict),
            permit.ordinal_admission(),
            collection,
        )?;
        source.delete_all().await?;
        // The R-tree entries, the sparse entries and their source rows clear
        // in the same batch.
        #[cfg(feature = "spatial")]
        let spatial = prepare_clear(engine, permit, collection).await?;
        let sparse = PreparedSparseClear::prepare(
            &engine.sparse_state,
            engine.storage.as_ref(),
            &[collection],
        )
        .await?;
        #[cfg(feature = "spatial")]
        let locks = locks.with_spatial_clear(spatial.mutation, spatial.queues);
        commit_strict_unit(
            engine,
            permit,
            collection,
            source,
            locks.with_sparse_clear(sparse),
            StrictVectorWrites::Clear,
        )
        .await?;
        return Ok(truncated());
    }
    // The sparse entries and their source rows clear in the batch. The clear
    // prepares before the rows, so their derived change keeps no entry.
    let mut sparse =
        PreparedSparseClear::prepare(&engine.sparse_state, engine.storage.as_ref(), &[collection])
            .await?;
    // The rows and every vector bucket of the collection commit in one batch.
    // The vector lease comes before the native candidate, as every vector source takes it.
    #[cfg(feature = "vector")]
    let mut vectors = PreparedVectorGroup::begin(&engine.vector_state).await;
    let mut history = HistoryWrite::begin(engine, permit, collection).await?;
    {
        let mut crdt = engine.crdt.lock().map_err(|_| LiteError::LockPoisoned)?;
        let ids = crdt.list_ids(collection);
        let rows: Vec<_> = ids
            .iter()
            .map(|id| (id.as_str(), CrdtUnitWrite::Delete))
            .collect();
        history.apply(&mut crdt, collection, &rows)?;
    }
    #[cfg(feature = "vector")]
    crate::query::physical_visitor::stage_collection_clear(
        &mut vectors,
        permit.ordinal_admission(),
        &engine.vector_state,
        collection,
    )
    .await?;
    let Some(mut source) = history.prepare(engine, collection).await? else {
        return Err(LiteError::Corrupted {
            detail: format!("truncate of '{collection}' lost its native candidate"),
        });
    };
    #[cfg(feature = "vector")]
    let (writes, publications, lease) = vectors.into_parts();
    #[cfg(feature = "vector")]
    {
        source.writes.extend(writes);
        source.retained_guards.push(Box::new(lease));
    }
    // The R-tree entries and their source rows clear in the same batch.
    #[cfg(feature = "spatial")]
    {
        let spatial = prepare_clear(engine, permit, collection).await?;
        let mut mutation = spatial.mutation;
        source.writes.extend(mutation.take_writes()?);
        source.chain_finalizer(Box::new(mutation));
        #[cfg(not(target_arch = "wasm32"))]
        source.native_queues.extend(
            spatial
                .queues
                .into_iter()
                .map(crate::storage::prepared_outbound::PreparedOutboundBatch::Native),
        );
        // Lite on wasm keeps no spatial outbound queue.
        #[cfg(target_arch = "wasm32")]
        drop(spatial.queues);
    }
    source.writes.extend(sparse.take_writes());
    #[cfg(feature = "fts")]
    source.chain_finalizer(Box::new(crate::query::text_index::ClearTextSuspended::new(
        Arc::clone(&engine.fts_state),
        collection,
        true,
    )));
    #[cfg(feature = "vector")]
    source
        .with_publication((publications, sparse))
        .execute()
        .await?;
    #[cfg(not(feature = "vector"))]
    source.with_publication(sparse).execute().await?;
    Ok(truncated())
}

#[cfg(test)]
mod tests {
    #[tokio::test]
    async fn truncate_keeps_declared_fields_and_marks_checkpoint_incomplete()
    -> Result<(), Box<dyn std::error::Error>> {
        use crate::engine::fts::catalog::SearchDeclaration;
        use nodedb_types::Value;
        use std::collections::BTreeMap;
        let storage = crate::PagedbStorageMem::open_in_memory().await?;
        let db = crate::NodeDbLite::open(storage).await?;
        let declaration = SearchDeclaration {
            name: "fts_docs".into(),
            fields: vec!["body".into()],
            analyzer: "standard".into(),
            fuzzy: false,
        };
        {
            let mut manager = db
                .query_engine
                .fts_state
                .manager
                .lock()
                .map_err(|_| crate::error::LiteError::LockPoisoned)?;
            let record = manager.next_declaration_record("docs", &Some(declaration.clone()))?;
            manager.load_declarations(BTreeMap::from([("docs".into(), record)]));
            manager.ensure_declaration_indices()?;
        }
        let bytes = zerompk::to_msgpack_vec(&Value::Object(std::collections::HashMap::from([(
            "body".into(),
            Value::String("searchable".into()),
        )])))?;
        super::super::point_put(&db.query_engine, "docs", "one", &bytes).await?;
        let guard = db.query_engine.fts_state.admit_mutation().await?;
        let result = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            super::truncate_coordinated(&db.query_engine, Some(guard.permit()), "docs"),
        )
        .await?;
        guard.finish(result)?;
        let revisions = {
            let manager = db
                .query_engine
                .fts_state
                .manager
                .lock()
                .map_err(|_| crate::error::LiteError::LockPoisoned)?;
            assert_eq!(manager.declaration_for("docs"), Some(&declaration));
            assert!(
                manager
                    .checkpoint_data()
                    .0
                    .contains_key(&crate::engine::fts::manager::index_key("docs", "body"))
            );
            manager.declaration_revisions()
        };
        assert!(
            !crate::engine::fts::checkpoint::checkpoint_compatible(
                db.query_engine.storage.as_ref(),
                &revisions
            )
            .await?
        );
        assert!(
            !db.query_engine
                .crdt
                .lock()
                .map_err(|_| crate::error::LiteError::LockPoisoned)?
                .exists("docs", "one")
        );
        Ok(())
    }
}
