// SPDX-License-Identifier: Apache-2.0

//! The in-place clear of one collection's block candidate, per engine.
//!
//! Each clear makes the same row changes the engine's single-statement
//! truncate makes, over the candidate instead of the published rows. So a
//! row the block wrote before the truncate goes too. Each returns the
//! marker its COMMIT applies.

#[cfg(feature = "vector")]
use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::sync::Arc;

#[cfg(feature = "columnar")]
use crate::engine::columnar::TruncateMode;
use crate::engine::crdt::engine::CrdtUnitWrite;
use crate::engine::fts::coordinator::TextMutationPermit;
#[cfg(feature = "vector")]
use crate::engine::fts::ordinal_admission::OrdinalAdmission;
#[cfg(feature = "vector")]
use crate::engine::index_integration::has_vector_column;
use crate::engine::strict::prepared::PreparedStrictUnit;
#[cfg(feature = "vector")]
use crate::engine::vector::VectorIndexKey;
#[cfg(feature = "vector")]
use crate::engine::vector::prepared_source::VectorSourceMutation;
use crate::error::LiteError;
#[cfg(feature = "vector")]
use crate::nodedb::LockExt;
#[cfg(all(feature = "columnar", feature = "vector"))]
use crate::query::columnar_ops::writes::RowDerived;
use crate::query::document_ops::row_valid_time::RowValidTimes;
use crate::query::engine::LiteQueryEngine;
#[cfg(all(feature = "columnar", feature = "vector"))]
use crate::query::timeseries_ops::truncate::ended_rows;
use crate::storage::engine::{StorageEngine, WriteOp};

#[cfg(feature = "columnar")]
use super::super::block::StagedColumnar;
use super::super::block::{BlockState, TxnBlock};
#[cfg(feature = "vector")]
use super::super::vector::StagedVectors;
use super::marker::{Overlays, TruncateMarker};

/// Take the block's write guards before its truncate, as every write does.
///
/// A physical truncate with no permit runs only in a block that already
/// holds them.
async fn begin<S: StorageEngine>(
    state: &mut BlockState,
    engine: &LiteQueryEngine<S>,
    permit: Option<&TextMutationPermit>,
) -> Result<(), LiteError> {
    match permit {
        Some(permit) => state.begin_write(engine, permit).await,
        None if state.history.is_some() => Ok(()),
        None => Err(LiteError::Corrupted {
            detail: "a truncate inside a transaction block ran before the block took its write \
                     guards"
                .into(),
        }),
    }
}

/// Delete every current row of schemaless collection `collection` in the
/// block's native candidate, and every vector of each bucket it owns.
pub(super) async fn schemaless<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    permit: Option<&TextMutationPermit>,
    block: &TxnBlock,
    collection: &str,
) -> Result<TruncateMarker, LiteError> {
    let mut state = block.state()?;
    begin(&mut state, engine, permit).await?;
    #[cfg(feature = "vector")]
    state.hold_vector_lease(engine).await;
    let BlockState {
        history,
        valid_times,
        #[cfg(feature = "vector")]
        vectors,
        ..
    } = &mut *state;
    let history = history.as_mut().ok_or_else(|| LiteError::Corrupted {
        detail: format!("a truncate of '{collection}' found its block without a candidate"),
    })?;
    history.join(engine, collection).await?;
    let keeps_history = history.keeps_history_of(collection);
    let valid_times = valid_times
        .entry(collection.to_owned())
        .or_insert_with(|| RowValidTimes::new(collection, keeps_history));
    let mut ids: BTreeSet<String> = engine
        .crdt
        .lock()
        .map_err(|_| LiteError::LockPoisoned)?
        .list_ids(collection)
        .into_iter()
        .collect();
    for (id, row) in history.candidate_rows(collection).unwrap_or_default() {
        match row {
            Some(_) => ids.insert(id),
            None => ids.remove(&id),
        };
    }
    {
        let mut crdt = engine.crdt.lock().map_err(|_| LiteError::LockPoisoned)?;
        let rows: Vec<(&str, CrdtUnitWrite<'_>)> = ids
            .iter()
            .map(|id| (id.as_str(), CrdtUnitWrite::Delete))
            .collect();
        history.apply(&mut crdt, collection, &rows)?;
    }
    for id in &ids {
        valid_times.end(id);
    }
    #[cfg(feature = "vector")]
    clear_buckets(engine, history.ordinal_admission(), vectors, collection).await?;
    Ok(TruncateMarker {
        overlays: Overlays::Spatial,
        ..TruncateMarker::default()
    })
}

/// Stage the delete of every vector of each configured bucket `collection`
/// owns: the durable ones and the ones the block staged. COMMIT restarts a
/// bucket's graph empty when no later write leaves a vector in it.
#[cfg(feature = "vector")]
async fn clear_buckets<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    admission: OrdinalAdmission<'_>,
    vectors: &mut BTreeMap<VectorIndexKey, StagedVectors>,
    collection: &str,
) -> Result<(), LiteError> {
    let buckets = crate::query::physical_visitor::vector_direct::configured_buckets(
        &engine.vector_state,
        collection,
    )
    .await?;
    for key in buckets {
        let durable =
            crate::engine::vector::durable::load_collection(&*engine.storage, &key).await?;
        let primary = engine
            .vector_state
            .per_index_config
            .lock_or_recover()
            .get(&key)
            .cloned();
        let staged = vectors.entry(key.clone()).or_insert_with(|| {
            let mut staged = StagedVectors::new(collection, key.field());
            staged.primary = primary;
            staged
        });
        let mut ids: BTreeSet<String> = durable.into_iter().map(|(id, _)| id).collect();
        for (id, vector) in staged.finals() {
            match vector {
                Some(_) => ids.insert(id),
                None => ids.remove(&id),
            };
        }
        let ordinal = crate::runtime::next_system_ordinal(admission);
        staged.mutations.extend(
            ids.into_iter()
                .map(|document_id| VectorSourceMutation::Delete {
                    document_id,
                    ordinal,
                }),
        );
        staged.reset = true;
    }
    Ok(())
}

/// Delete every current row of strict collection `collection` in the
/// block's candidate. A VECTOR column stages its deletes at COMMIT.
pub(super) async fn strict<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    permit: Option<&TextMutationPermit>,
    block: &TxnBlock,
    collection: &str,
) -> Result<TruncateMarker, LiteError> {
    let schema = engine
        .strict
        .schema(collection)
        .ok_or_else(|| LiteError::collection_not_found("strict", collection))?;
    let mut state = block.state()?;
    begin(&mut state, engine, permit).await?;
    #[cfg(feature = "vector")]
    if has_vector_column(&schema.columns) {
        state.hold_vector_lease(engine).await;
    }
    state.hold_index_rows(engine).await;
    let candidate = match state.strict.remove(collection) {
        Some(candidate) => candidate,
        None => PreparedStrictUnit::begin(
            Arc::clone(&engine.strict),
            state.ordinal_admission()?,
            collection,
        )?
        .into_candidate(),
    };
    let mut source = PreparedStrictUnit::resume(Arc::clone(&engine.strict), candidate);
    let cleared = source.delete_current().await;
    state
        .strict
        .insert(collection.to_owned(), source.into_candidate());
    cleared?;
    // A bitemporal collection keeps the text of its history.
    Ok(TruncateMarker {
        overlays: if schema.bitemporal {
            Overlays::Spatial
        } else {
            Overlays::SpatialAndText
        },
        ..TruncateMarker::default()
    })
}

/// Delete every key of KV collection `collection`: the published ones and
/// the ones the block staged.
pub(super) async fn kv<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    permit: Option<&TextMutationPermit>,
    block: &TxnBlock,
    collection: &str,
) -> Result<TruncateMarker, LiteError> {
    let mut state = block.state()?;
    begin(&mut state, engine, permit).await?;
    let published = crate::query::kv_ops::indexes::kv_row_deletes(&*engine.storage, collection)
        .await?
        .into_iter()
        .filter_map(|write| match write {
            WriteOp::Delete { key, .. } => Some(key),
            _ => None,
        })
        .collect();
    state
        .kv
        .entry(collection.to_owned())
        .or_default()
        .truncate(published);
    Ok(TruncateMarker::default())
}

/// Clear the block's candidate of columnar or spatial collection
/// `collection`. A bitemporal collection closes every current key at the
/// ordinal `mode` resolves to and keeps its history.
#[cfg(feature = "columnar")]
pub(super) async fn columnar<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    permit: Option<&TextMutationPermit>,
    block: &TxnBlock,
    collection: &str,
    mode: TruncateMode,
) -> Result<TruncateMarker, LiteError> {
    if engine.columnar.schema(collection)?.is_none() {
        return Err(LiteError::collection_not_found("columnar", collection));
    }
    let mut state = block.state()?;
    begin(&mut state, engine, permit).await?;
    clear_columnar(engine, &mut state, collection, mode).await?;
    Ok(TruncateMarker {
        overlays: Overlays::SpatialAndText,
        ..TruncateMarker::default()
    })
}

/// Clear timeseries collection `collection`: its columnar candidate when it
/// has a columnar schema, and at COMMIT its metric samples.
#[cfg(feature = "columnar")]
pub(super) async fn timeseries<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    permit: Option<&TextMutationPermit>,
    block: &TxnBlock,
    collection: &str,
) -> Result<TruncateMarker, LiteError> {
    let mut state = block.state()?;
    begin(&mut state, engine, permit).await?;
    if engine.columnar.schema(collection)?.is_some() {
        clear_columnar(engine, &mut state, collection, TruncateMode::Now).await?;
    }
    Ok(TruncateMarker {
        overlays: Overlays::SpatialAndText,
        metric: true,
        restart_identity: false,
    })
}

#[cfg(feature = "columnar")]
async fn clear_columnar<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    state: &mut BlockState,
    collection: &str,
    mode: TruncateMode,
) -> Result<(), LiteError> {
    let end = mode.resolve(state.ordinal_admission()?);
    let mut staged = match state.columnar.remove(collection) {
        Some(staged) => staged,
        None => StagedColumnar::new(engine.columnar.prepare_mutation(collection).await?),
    };
    #[cfg(feature = "vector")]
    let ended = match ended_vectors(engine, state, collection, end).await {
        Ok(ended) => ended,
        Err(error) => {
            state.columnar.insert(collection.to_owned(), staged);
            return Err(error);
        }
    };
    let retired = engine
        .columnar
        .truncate_candidate(collection, &mut staged.prepared, end)
        .await;
    if let Ok(retired) = &retired {
        staged.retired.extend_from_slice(retired);
        // A truncated row never reaches the outbound queue.
        staged.written.clear();
        staged.changed = true;
        // No row the block wrote before the truncate keeps a vector node,
        // and every published node of the collection leaves.
        #[cfg(feature = "vector")]
        {
            staged.derived_vectors = ended;
        }
    }
    state.columnar.insert(collection.to_owned(), staged);
    retired.map(drop)
}

/// The vector node deletes of every published row of columnar collection
/// `collection`, for a truncate of the block that ends at `end`.
///
/// The R-tree entries are not among them: COMMIT clears every entry of the
/// collection. A delete stamps the truncate's close ordinal, or an ordinal
/// drawn under the block's admission for a truncate that erases history.
/// A delete that stages takes the block's vector lease.
#[cfg(all(feature = "columnar", feature = "vector"))]
async fn ended_vectors<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    state: &mut BlockState,
    collection: &str,
    end: crate::engine::columnar::TruncateEnd,
) -> Result<BTreeMap<VectorIndexKey, Vec<VectorSourceMutation>>, LiteError> {
    let Some(schema) = engine.columnar.schema(collection)? else {
        return Err(LiteError::collection_not_found("columnar", collection));
    };
    let ended = ended_rows(engine, collection, &schema.columns).await?;
    if ended.is_empty() {
        return Ok(BTreeMap::new());
    }
    let ordinal = match end.close_stamp() {
        Some(ordinal) => ordinal,
        None => crate::runtime::next_system_ordinal(state.ordinal_admission()?),
    };
    let derived = RowDerived::of_ended(
        &engine.crs_context(),
        collection,
        &schema.columns,
        &ended,
        ordinal,
    )?;
    if !derived.vectors.is_empty() {
        state.hold_vector_lease(engine).await;
    }
    Ok(derived.vectors)
}
