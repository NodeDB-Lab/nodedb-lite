// SPDX-License-Identifier: Apache-2.0

//! The one storage batch a transaction block's COMMIT writes.
//!
//! The schemaless document candidates, the strict candidates, the
//! columnar-family candidates, the KV buffer, the staged vector changes,
//! the truncate markers, the edge writes and the public sparse writes merge
//! into one owned source commit. It persists under one receipt, and every
//! engine publishes after it.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use nodedb_mem::{EngineId, ScopedMemory};
use nodedb_types::{DatabaseId, TenantId};
use tokio::sync::OwnedMutexGuard;

use crate::engine::fts::coordinator::TextMutationPermit;
use crate::engine::sparse_vector::clear::PreparedSparseClear;
use crate::engine::spatial::prepared::{PreparedSpatialMutation, SpatialStep};
use crate::engine::strict::prepared::StrictCandidate;
use crate::engine::vector::VectorIndexKey;
use crate::engine::vector::prepared_source::{PreparedVectorGroup, VectorPreparationLease};
use crate::error::LiteError;
use crate::query::document_ops::history_writes::HistoryWrite;
use crate::query::document_ops::row_valid_time::RowValidTimes;
use crate::query::document_ops::source_commit::{OwnedSourceCommit, prepare_columnar_commit};
use crate::query::document_ops::unit::{BlockStrict, prepare_block_strict};
use crate::query::engine::LiteQueryEngine;
use crate::storage::engine::StorageEngine;
use crate::storage::source_commit::AnyPublication;

use super::block::{BlockState, StagedColumnar};
use super::graph::{GraphCommit, StagedGraph};
use super::kv::{StagedKv, prepare_kv_commit};
use super::truncate::commit::Retired;
use super::truncate::marker::TruncateMarker;
use super::vector::StagedVectors;

/// Publish everything `staged` holds in one storage batch under one receipt.
///
/// Each touched collection's derived text and sparse changes come from its
/// final candidate rows. A block that changed nothing publishes nothing.
///
/// The parts prepare in lock order. The block holds the KV write-order
/// lock, the bitemporal build guard, the DDL guard and any vector lease.
/// The index row lock follows, then the KV source gate.
///
/// The parts join the batch in a fixed order: documents, KV, strict,
/// columnar, vector-primary, truncates, graph, spatial, the vector group,
/// then sparse. Their publications and finalizers run in that order.
pub(super) async fn publish<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    permit: &TextMutationPermit,
    staged: BlockState,
) -> Result<(), LiteError> {
    let BlockState {
        history,
        valid_times,
        strict,
        columnar,
        index_rows,
        kv,
        kv_order,
        vectors,
        vector_lease,
        truncates,
        graph,
        spatial,
        sparse,
    } = staged;
    // Every write of the block begins the history write first.
    let Some(mut history) = history else {
        return Ok(());
    };
    // The sparse clear of each truncated collection prepares before the
    // derived changes, so the block's later rows keep no earlier entry.
    let sparse_clear = super::truncate::commit::prepare_sparse_clear(engine, &truncates).await?;
    // A document write staged after a public sparse write of the same
    // document drops it, before the candidates leave for the batch.
    let sparse = super::sparse::later_than_documents(
        engine,
        sparse,
        &super::sparse::DocumentCandidates {
            history: &history,
            strict: &strict,
            columnar: &columnar,
        },
    )?;
    let mut block = prepare_documents(engine, permit, &mut history, &valid_times).await?;
    let ordinal = history.ordinal();
    let rows = RowParts {
        index_rows,
        strict,
        kv,
        vector_lease,
    };
    let mut group = join_kv_and_strict(engine, permit, &mut block, rows).await?;
    let retired = join_columnar(engine, permit, &mut block, columnar, group.as_mut()).await?;
    if let Some(group) = group.as_mut() {
        block.changed |= stage_vector_primary(engine, &mut block.merged, group, vectors).await?;
    }
    let overlays = OverlayParts {
        ordinal,
        truncates: &truncates,
        sparse_clear,
        graph,
        spatial,
    };
    join_overlays(engine, &mut block, overlays).await?;
    if let Some(group) = group {
        join_vector_group(&mut block, group);
    }
    if !sparse.is_empty() {
        // The live indexes take the block's sparse writes once the batch
        // commits, after its truncates and derived changes publish.
        super::sparse::join(engine, &mut block.merged, ordinal, sparse)?;
        block.changed = true;
    }
    if !block.changed {
        return Ok(());
    }
    let result = block.merged.execute().await;
    // The history write keeps the block's guards until the batch resolves.
    drop(history);
    drop(kv_order);
    result?;
    super::truncate::commit::finish(engine, &truncates, retired).await
}

/// The one commit every part of a block joins, and whether a part changed.
struct Assembly<S: StorageEngine> {
    merged: OwnedSourceCommit<S, Vec<AnyPublication>>,
    changed: bool,
}

/// Prepare the block's schemaless documents as the commit the other parts
/// join. A block with no document change starts from an empty commit.
async fn prepare_documents<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    permit: &TextMutationPermit,
    history: &mut HistoryWrite,
    valid_times: &HashMap<String, RowValidTimes>,
) -> Result<Assembly<S>, LiteError> {
    let intervals = valid_times
        .iter()
        .map(|(collection, times)| (collection.clone(), times.intervals().clone()))
        .collect();
    let documents = history.prepare_block(engine, &intervals).await?;
    let changed = documents.is_some();
    let merged = match documents {
        Some(commit) => commit.with_publication(Vec::new()),
        None => empty_commit(engine, permit),
    };
    Ok(Assembly { merged, changed })
}

/// The block parts that prepare under the index row lock.
struct RowParts {
    /// The index row lock the block holds, if any.
    index_rows: Option<OwnedMutexGuard<()>>,
    strict: BTreeMap<String, StrictCandidate>,
    kv: BTreeMap<String, StagedKv>,
    vector_lease: Option<VectorPreparationLease>,
}

/// Join the block's KV and strict writes to `block`, under the index row
/// lock. Returns the vector group the strict rows stage their vectors into.
///
/// The row lock is taken before the KV part prepares. The vector group is
/// built after the KV part and before the strict part.
async fn join_kv_and_strict<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    permit: &TextMutationPermit,
    block: &mut Assembly<S>,
    parts: RowParts,
) -> Result<Option<PreparedVectorGroup<S>>, LiteError> {
    let RowParts {
        index_rows,
        strict,
        kv,
        vector_lease,
    } = parts;
    let rows = match index_rows {
        Some(rows) => Some(rows),
        None if !strict.is_empty() || !kv.is_empty() => {
            Some(Arc::clone(&engine.indexes.durable_rows).lock_owned().await)
        }
        None => None,
    };
    for commit in prepare_kv_commit(engine, permit, kv).await? {
        block.merged.absorb_source(commit)?;
        block.changed = true;
    }
    let mut group =
        vector_lease.map(|lease| PreparedVectorGroup::with_lease(&engine.vector_state, lease));
    if let Some(rows) = rows {
        if strict.is_empty() {
            block.merged.retained_guards.push(Box::new(rows));
        } else {
            match prepare_block_strict(engine, permit, strict, rows, group.as_mut()).await? {
                BlockStrict::Changed(commit) => {
                    block.merged.absorb_source(*commit)?;
                    block.changed = true;
                }
                // The KV part publishes index entries under the same lock.
                BlockStrict::Unchanged(rows) => block.merged.retained_guards.push(Box::new(rows)),
            }
        }
    }
    Ok(group)
}

/// Join every changed columnar-family candidate to `block`. Returns the
/// segments the block's truncates retired, for removal once the batch is
/// durable.
///
/// The vector node deletes of each candidate's deleted rows stage into
/// `group`, which the block's vector lease backs.
async fn join_columnar<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    permit: &TextMutationPermit,
    block: &mut Assembly<S>,
    columnar: BTreeMap<String, StagedColumnar>,
    mut group: Option<&mut PreparedVectorGroup<S>>,
) -> Result<Vec<Retired>, LiteError> {
    let mut retired = Vec::new();
    for (collection, mut staged) in columnar {
        if !staged.changed {
            continue;
        }
        let vector_removals = std::mem::take(&mut staged.vector_removals);
        if !vector_removals.is_empty() {
            // A delete that stages a node delete takes the block's vector lease.
            let Some(group) = group.as_deref_mut() else {
                return Err(LiteError::Corrupted {
                    detail: format!(
                        "columnar collection '{collection}' staged a vector node delete \
                         without the block's vector lease"
                    ),
                });
            };
            crate::query::columnar_ops::writes::RowRemovals::stage_vectors(vector_removals, group)
                .await?;
            block.changed = true;
        }
        if !staged.retired.is_empty() {
            retired.push(Retired {
                collection: collection.clone(),
                segments: staged.retired.clone(),
                lease: staged.prepared.retain_lease(),
            });
        }
        // The block holds the DDL guard, so the commit takes none of its own.
        let commit = prepare_columnar_commit(
            engine,
            permit,
            &collection,
            staged.prepared,
            &staged.written,
            Vec::new(),
        )
        .await?;
        block.merged.absorb_source(commit)?;
        block.changed = true;
    }
    Ok(retired)
}

/// The block's truncates and overlay writes.
struct OverlayParts<'a> {
    /// The ordinal of the block's history write.
    ordinal: i64,
    truncates: &'a BTreeMap<String, TruncateMarker>,
    /// The sparse clear of each truncated collection.
    sparse_clear: Option<PreparedSparseClear>,
    graph: StagedGraph,
    spatial: Vec<SpatialStep>,
}

/// Join the block's truncates, then its edge writes, then its spatial
/// writes to `block`. The spatial part publishes after the truncates clear
/// their R-trees.
async fn join_overlays<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    block: &mut Assembly<S>,
    overlays: OverlayParts<'_>,
) -> Result<(), LiteError> {
    let OverlayParts {
        ordinal,
        truncates,
        sparse_clear,
        graph,
        spatial,
    } = overlays;
    let mut removed = Vec::new();
    if !truncates.is_empty() {
        // A truncate stores no text history, so its ended text lives until the purge.
        let stamp = crate::engine::fts::manager::TextStamp::transient(ordinal);
        removed = super::truncate::commit::prepare(
            engine,
            &mut block.merged,
            truncates,
            stamp,
            sparse_clear,
        )
        .await?;
        block.changed = true;
    }
    if !graph.is_empty() {
        // The live CSR takes the block's edge writes once the batch commits.
        let GraphCommit { writes, steps } = graph.prepare_commit(engine).await?;
        block.merged.writes.extend(writes);
        block.merged.chain_finalizer(steps);
        block.changed = true;
    }
    if !spatial.is_empty() || !removed.is_empty() {
        // The live R-trees take the block's spatial writes once the batch
        // commits, after the truncates of the block clear theirs.
        let cleared: Vec<&str> = truncates
            .iter()
            .filter(|(_, marker)| marker.overlays != super::truncate::marker::Overlays::None)
            .map(|(collection, _)| collection.as_str())
            .collect();
        let staged = StagedSpatial {
            ordinal,
            cleared: &cleared,
            removed,
            steps: spatial,
        };
        stage_spatial(engine, &mut block.merged, staged).await?;
        block.changed = true;
    }
    Ok(())
}

/// Join the vector group's writes and publications to `block`. The commit
/// keeps the group's lease until the batch resolves.
fn join_vector_group<S: StorageEngine>(block: &mut Assembly<S>, group: PreparedVectorGroup<S>) {
    let (writes, sources, lease) = group.into_parts();
    if !sources.is_empty() {
        block.changed = true;
    }
    block.merged.writes.extend(writes);
    // The live graphs change only after the batch commits.
    let publications = block.merged.publication.get_or_insert_with(Vec::new);
    publications.extend(sources.into_iter().map(AnyPublication::new));
    block.merged.retained_guards.push(Box::new(lease));
}

/// Prepare the staged changes of every vector-primary index into `group`,
/// with their outbound queue entries. Returns whether any index changed.
async fn stage_vector_primary<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    merged: &mut OwnedSourceCommit<S, Vec<AnyPublication>>,
    group: &mut PreparedVectorGroup<S>,
    vectors: BTreeMap<VectorIndexKey, StagedVectors>,
) -> Result<bool, LiteError> {
    #[cfg(not(target_arch = "wasm32"))]
    let gate = engine
        .sync_gate
        .read()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .clone();
    let mut changed = false;
    for (key, staged) in vectors {
        let reset = staged.restarts_empty();
        let StagedVectors {
            collection,
            field,
            mutations,
            primary,
            outbound,
            reset: _,
            #[cfg(not(target_arch = "wasm32"))]
            pending,
        } = staged;
        #[cfg(not(target_arch = "wasm32"))]
        let no_pending = pending.is_empty();
        #[cfg(target_arch = "wasm32")]
        let no_pending = true;
        if mutations.is_empty() && outbound.is_empty() && no_pending && !reset {
            continue;
        }
        changed = true;
        // A vector API delete on an index that was never configured queues
        // its entry and leaves the index untouched.
        if !mutations.is_empty() || !outbound.is_empty() || reset {
            group
                .push_configured(key, mutations, primary, reset)
                .await?;
        }
        // A vector API write queues the entries it named, ungated.
        #[cfg(not(target_arch = "wasm32"))]
        if !pending.is_empty()
            && let Some(queue) = &engine.vector_outbound
        {
            let batch = queue.prepare_entries(pending).await?;
            merged
                .native_queues
                .push(crate::storage::prepared_outbound::PreparedOutboundBatch::Vector(batch));
        }
        #[cfg(not(target_arch = "wasm32"))]
        if let Some(queue) = crate::query::physical_visitor::vector_direct::outbound::prepare(
            engine,
            &collection,
            &field,
            outbound,
            gate.clone(),
        )
        .await?
        {
            merged
                .native_queues
                .push(crate::storage::prepared_outbound::PreparedOutboundBatch::Vector(queue));
        }
        // Lite on wasm keeps no vector outbound queue.
        #[cfg(target_arch = "wasm32")]
        let _ = (engine, &collection, &field, outbound, &merged);
    }
    Ok(changed)
}

/// The spatial writes a block stages for its COMMIT.
struct StagedSpatial<'a> {
    /// The ordinal every step stamps.
    ordinal: i64,
    /// The collections the block's truncates clear before the steps apply.
    cleared: &'a [&'a str],
    /// A removal for each source row the block's truncates remove.
    removed: Vec<SpatialStep>,
    steps: Vec<SpatialStep>,
}

/// Check the block's spatial writes against the live R-trees, after the
/// block's truncates clear theirs, and join them to `merged`. The outbound
/// entries of the truncates' removals and of the writes join in one order.
async fn stage_spatial<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    merged: &mut OwnedSourceCommit<S, Vec<AnyPublication>>,
    staged: StagedSpatial<'_>,
) -> Result<(), LiteError> {
    let StagedSpatial {
        ordinal,
        cleared,
        mut removed,
        steps,
    } = staged;
    let mut mutation = PreparedSpatialMutation::new(engine.spatial_handles(), ordinal);
    for collection in cleared {
        mutation.cleared_before(collection);
    }
    removed.extend(steps.iter().cloned());
    mutation.stage(steps)?;
    merged.writes.extend(mutation.take_writes()?);
    let queues = engine.spatial_outbound_batches(&removed).await?;
    #[cfg(not(target_arch = "wasm32"))]
    merged.native_queues.extend(
        queues
            .into_iter()
            .map(crate::storage::prepared_outbound::PreparedOutboundBatch::Native),
    );
    // Lite on wasm keeps no spatial outbound queue.
    #[cfg(target_arch = "wasm32")]
    drop(queues);
    merged.chain_finalizer(Box::new(mutation));
    Ok(())
}

/// An owned commit with no source of its own, for the other sources to join.
pub(super) fn empty_commit<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    permit: &TextMutationPermit,
) -> OwnedSourceCommit<S, Vec<AnyPublication>> {
    OwnedSourceCommit {
        storage: Arc::clone(&engine.storage),
        publication: Some(Vec::new()),
        retained_guards: Vec::new(),
        #[cfg(not(target_arch = "wasm32"))]
        native_queues: Vec::new(),
        crdt: Arc::clone(&engine.crdt),
        fts: Arc::clone(&engine.fts_state),
        indexes: Arc::clone(&engine.indexes),
        sparse: Arc::clone(&engine.sparse_state),
        units: Vec::new(),
        prerequisite_memory: Some(ScopedMemory::new(
            Arc::clone(&engine.governor),
            DatabaseId::DEFAULT,
            TenantId::new(0),
            EngineId::Crdt,
        )),
        derived: Vec::new(),
        writes: Vec::new(),
        permit: permit.clone(),
        guards: Vec::new(),
        finalizer: None,
    }
}
