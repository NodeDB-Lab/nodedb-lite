// SPDX-License-Identifier: Apache-2.0

//! The retirement of a conversion's source, and of a dropped collection.
//!
//! One batch removes the source rows with the entries they derive, moves
//! the sparse entries to the converted row ids, and writes the target's
//! collection metadata:
//!
//! - A strict source leaves with its history, schema, every index on it,
//!   its vector nodes and its R-tree entries.
//! - A schemaless source deletes every document, each with its outbound
//!   delta, and leaves with its vector nodes and R-tree entries. Every
//!   index on it and every key-value row it holds leave in the same batch.
//!
//! An entry under an id a converted row also carries belongs to that row,
//! so it stays. The retirement queues what a drop of the source queues.

use std::collections::HashSet;

use nodedb_types::Namespace;
use nodedb_types::value::Value;

use crate::engine::fts::coordinator::TextMutationPermit;
use crate::engine::fts::manager::TextStamp;
use crate::engine::sparse_vector::clear::{PreparedSparseClear, PreparedSparseReplacement};
use crate::engine::spatial::prepared::{PreparedSpatialMutation, removals};
use crate::engine::vector::prepared_source::{
    PreparedVectorDrop, PreparedVectorGroup, VectorPreparationLease, VectorSourceMutation,
};
use crate::error::LiteError;
use crate::index::PreparedIndexDrop;
use crate::nodedb::LockExt;
use crate::query::document_ops::history_writes::HistoryWrite;
use crate::query::engine::LiteQueryEngine;
use crate::query::text_index::PreparedTextPublication;
use crate::runtime::next_system_ordinal;
use crate::storage::engine::{StorageEngine, WriteOp};
use crate::storage::source_commit::PreparedSourcePublication;

use super::super::strict_retire::StrictRetirement;
use super::source::{ConvertSource, SourceKind};

/// What a retirement moves to the converted rows. A drop moves nothing.
pub(in crate::query::ddl) struct Landing<'a> {
    /// The storage id of every converted row.
    pub(in crate::query::ddl) ids: HashSet<&'a str>,
    /// Each converted row's sparse source, `(id, fields)`.
    pub(in crate::query::ddl) sparse_rows: &'a [(&'a str, Option<Value>)],
    /// The target's collection metadata writes.
    pub(in crate::query::ddl) metadata: Vec<WriteOp>,
}

struct SchemalessRetirementArgs<'a, V, P> {
    permit: &'a TextMutationPermit,
    name: &'a str,
    ids: &'a [String],
    landed: &'a HashSet<&'a str>,
    ordinal: i64,
    order: crate::query::kv_ops::source::WriteOrderLease,
    vector_writes: Vec<WriteOp>,
    vector_pub: V,
    vector_lease: VectorPreparationLease,
    spatial: PreparedSpatialMutation,
    sparse_writes: Vec<WriteOp>,
    sparse_pub: P,
    metadata: Vec<WriteOp>,
}

/// The removals a retirement stages beside the source rows.
pub(super) struct SourceRemoval<S: StorageEngine> {
    /// The replacement of every sparse entry of the collection.
    pub(super) sparse: PreparedSparseReplacement,
    /// The vector node removals. The group holds the vector lease.
    pub(super) vectors: PreparedVectorGroup<S>,
    /// The R-tree entry removals.
    pub(super) spatial: PreparedSpatialMutation,
    /// The ordinal the removals stamp.
    pub(super) ordinal: i64,
}

impl<S: StorageEngine> LiteQueryEngine<S> {
    /// Retire `source`, the rows of `name` the columnar rows of `landing`
    /// replace, in one batch under `permit`. The source's indexes leave
    /// in that batch.
    ///
    /// Returns the ordinal the batch publishes. A failed batch changes
    /// nothing, so the source stays whole.
    pub(super) async fn retire_converted_source(
        &self,
        permit: &TextMutationPermit,
        name: &str,
        source: &ConvertSource,
        landing: Landing<'_>,
    ) -> Result<i64, LiteError> {
        match source.kind {
            SourceKind::Strict => {
                self.retire_strict_source(permit, name, &source.ids, landing)
                    .await
            }
            SourceKind::Schemaless => {
                self.retire_schemaless_source(permit, name, &source.ids, landing)
                    .await
            }
        }
    }

    /// Retire strict collection `name`, whose rows carry `ids`, with every
    /// index on it, in one batch under `permit`. Returns the ordinal the
    /// batch publishes.
    async fn retire_strict_source(
        &self,
        permit: &TextMutationPermit,
        name: &str,
        ids: &[String],
        landing: Landing<'_>,
    ) -> Result<i64, LiteError> {
        let SourceRemoval {
            mut sparse,
            vectors,
            spatial,
            ordinal,
        } = self
            .stage_source_removal(permit, name, ids, &landing)
            .await?;
        let (text_writes, text_pub) =
            self.stage_source_text_removal(name, ids, &landing.ids, ordinal)?;
        let (vector_writes, vector_pub, vector_lease) = vectors.into_parts();
        let mut sparse_writes = sparse.take_writes();
        sparse_writes.extend(text_writes);
        let retirement = StrictRetirement {
            vector_writes,
            vector_pub,
            vector_lease,
            spatial,
            sparse: (sparse, text_pub),
            sparse_writes,
            metadata: landing.metadata,
        };
        self.commit_strict_retirement(permit, name, retirement)
            .await?;
        Ok(ordinal)
    }

    /// Drop schemaless or key-value collection `name` in one batch under `permit`:
    /// every document, outbound delta, secondary index, KV row, vector index,
    /// R-tree, and sparse index leaves together.
    pub(in crate::query::ddl) async fn drop_schemaless_source(
        &self,
        permit: &TextMutationPermit,
        name: &str,
        ids: &[String],
        metadata: Vec<WriteOp>,
    ) -> Result<(), LiteError> {
        let order =
            crate::query::kv_ops::source::order(&self.kv_local, &self.fts_state.commits).await?;
        self.kv_local.forget_collection(name);
        let mut sparse =
            PreparedSparseClear::prepare(&self.sparse_state, self.storage.as_ref(), &[name])
                .await?;
        let vectors = PreparedVectorDrop::prepare(&self.vector_state, name).await?;
        let has_vector_keys = vectors.has_keys();
        let (vector_writes, vector_pub, vector_lease) = vectors.into_parts();
        let ordinal = next_system_ordinal(permit.ordinal_admission());
        let mut spatial = PreparedSpatialMutation::new(self.spatial_handles(), ordinal);
        drop(spatial.drop_collection(self.storage.as_ref(), name).await?);
        let sparse_writes = sparse.take_writes();
        let landed = HashSet::new();
        self.finish_schemaless_retirement(SchemalessRetirementArgs {
            permit,
            name,
            ids,
            landed: &landed,
            ordinal,
            order,
            vector_writes,
            vector_pub,
            vector_lease,
            spatial,
            sparse_writes,
            sparse_pub: sparse,
            metadata,
        })
        .await?;
        if has_vector_keys {
            PreparedVectorDrop::drain_dropped(&self.vector_state).await?;
        }
        Ok(())
    }

    /// Delete every document of `name`, each with its outbound delta, with
    /// the vector nodes and R-tree entries of `ids`, in one batch under
    /// `permit`. The collection's indexes and key-value rows leave in that
    /// batch. The caller drops or moves the collection's text. Returns the
    /// ordinal the batch publishes.
    ///
    /// A failed batch changes nothing, so the collection stays whole.
    pub(in crate::query::ddl) async fn retire_schemaless_source(
        &self,
        permit: &TextMutationPermit,
        name: &str,
        ids: &[String],
        landing: Landing<'_>,
    ) -> Result<i64, LiteError> {
        let order =
            crate::query::kv_ops::source::order(&self.kv_local, &self.fts_state.commits).await?;
        self.kv_local.forget_collection(name);
        let SourceRemoval {
            mut sparse,
            vectors,
            spatial,
            ordinal,
        } = self
            .stage_source_removal(permit, name, ids, &landing)
            .await?;
        let (vector_writes, vector_pub, vector_lease) = vectors.into_parts();
        let sparse_writes = sparse.take_writes();
        self.finish_schemaless_retirement(SchemalessRetirementArgs {
            permit,
            name,
            ids,
            landed: &landing.ids,
            ordinal,
            order,
            vector_writes,
            vector_pub,
            vector_lease,
            spatial,
            sparse_writes,
            sparse_pub: sparse,
            metadata: landing.metadata,
        })
        .await?;
        Ok(ordinal)
    }

    async fn finish_schemaless_retirement<
        V: PreparedSourcePublication,
        P: PreparedSourcePublication,
    >(
        &self,
        args: SchemalessRetirementArgs<'_, V, P>,
    ) -> Result<(), LiteError> {
        let SchemalessRetirementArgs {
            permit,
            name,
            ids,
            landed,
            ordinal,
            order,
            vector_writes,
            vector_pub,
            vector_lease,
            mut spatial,
            sparse_writes,
            sparse_pub,
            metadata,
        } = args;
        let (text_writes, text_pub) = self.stage_source_text_removal(name, ids, landed, ordinal)?;
        let (mut history, ddl) = HistoryWrite::begin_exclusive(self, permit, name).await?;
        {
            let mut crdt = self.crdt.lock().map_err(|_| LiteError::LockPoisoned)?;
            history.stage_clear(&mut crdt, name)?;
        }
        let mut commit = history.prepare_without_derived(self, name)?;
        let (index_writes, dropped): (_, PreparedIndexDrop) = self
            .indexes
            .prepare_collection_drop(&*self.storage, &self.fts_state.commits, name, &ddl)
            .await?;
        commit.writes.extend(index_writes);
        commit
            .writes
            .extend(crate::query::kv_ops::indexes::kv_row_deletes(&*self.storage, name).await?);
        commit.writes.extend(vector_writes);
        commit.retained_guards.push(Box::new(vector_lease));
        commit.writes.extend(spatial.take_writes()?);
        commit.chain_finalizer(Box::new(spatial));
        commit.writes.extend(sparse_writes);
        commit.writes.extend(text_writes);
        commit.writes.extend(metadata);
        commit.retained_guards.push(Box::new(ddl));
        commit.retained_guards.push(Box::new(order));
        commit
            .with_publication((vector_pub, (sparse_pub, (text_pub, dropped))))
            .execute()
            .await?;
        self.remove_schema_version(name);
        self.forget_field_rules(name)?;
        Ok(())
    }

    fn stage_source_text_removal(
        &self,
        name: &str,
        ids: &[String],
        landed: &HashSet<&str>,
        ordinal: i64,
    ) -> Result<(Vec<WriteOp>, Option<PreparedTextPublication>), LiteError> {
        if crate::nodedb::collection::is_reserved_collection(name) {
            return Ok((Vec::new(), None));
        }
        let stale: Vec<(&str, Option<Value>)> = ids
            .iter()
            .filter(|id| !landed.contains(id.as_str()))
            .map(|id| (id.as_str(), None))
            .collect();
        if stale.is_empty() {
            return Ok((Vec::new(), None));
        }
        let stamp = TextStamp::transient(ordinal);
        let (prepared, _) = self
            .fts_state
            .manager
            .lock_or_recover()
            .prepare_collection_documents_degradable(name, &stale, stamp)?;
        Ok((
            vec![crate::engine::fts::checkpoint::checkpoint_incomplete_op()?],
            Some(PreparedTextPublication::new(
                std::sync::Arc::clone(&self.fts_state),
                prepared,
            )),
        ))
    }

    /// Stage under `permit` the removal of every entry the source rows
    /// `ids` of `name` derive, but those of an id `landing` carries.
    ///
    /// The sparse part replaces every sparse entry of `name` with the
    /// entries `landing.sparse_rows` derive. While it lives, a document
    /// change of `name` writes its sparse blobs from its own rows only.
    /// The vector group takes the vector lease, before any other lock of
    /// the batch.
    pub(super) async fn stage_source_removal(
        &self,
        permit: &TextMutationPermit,
        name: &str,
        ids: &[String],
        landing: &Landing<'_>,
    ) -> Result<SourceRemoval<S>, LiteError> {
        let sparse = PreparedSparseReplacement::prepare(
            &self.sparse_state,
            self.storage.as_ref(),
            name,
            landing.sparse_rows,
        )
        .await?;
        let mut vectors = PreparedVectorGroup::begin(&self.vector_state).await;
        let ordinal = next_system_ordinal(permit.ordinal_admission());
        let spatial = self
            .stage_source_spatial_removal(name, &landing.ids, ordinal)
            .await?;
        self.stage_source_vector_removal(&mut vectors, name, ids, &landing.ids, ordinal)
            .await?;
        Ok(SourceRemoval {
            sparse,
            vectors,
            spatial,
            ordinal,
        })
    }

    /// Stage at `ordinal` the removal of every R-tree entry `name` holds
    /// under an id no row of `landed` carries.
    async fn stage_source_spatial_removal(
        &self,
        name: &str,
        landed: &HashSet<&str>,
        ordinal: i64,
    ) -> Result<PreparedSpatialMutation, LiteError> {
        let deletes =
            crate::engine::spatial::source::collection_deletes(self.storage.as_ref(), name).await?;
        let steps = removals(&deletes)
            .into_iter()
            .filter(|step| !landed.contains(step.doc_id.as_str()))
            .collect();
        let mut spatial = PreparedSpatialMutation::new(self.spatial_handles(), ordinal);
        spatial.stage(steps)?;
        Ok(spatial)
    }

    /// Stage into `group` at `ordinal` the removal of each source row of
    /// `ids` from every vector index of `name` that holds it. A row whose
    /// id a row of `landed` carries stays.
    async fn stage_source_vector_removal(
        &self,
        group: &mut PreparedVectorGroup<S>,
        name: &str,
        ids: &[String],
        landed: &HashSet<&str>,
        ordinal: i64,
    ) -> Result<(), LiteError> {
        let buckets = crate::query::physical_visitor::vector_direct::configured_buckets(
            &self.vector_state,
            name,
        )
        .await?;
        for key in buckets {
            let mut deletes = Vec::new();
            for id in ids.iter().filter(|id| !landed.contains(id.as_str())) {
                let row_key = crate::engine::vector::durable::layout::key(&key, id)?;
                let stored = self
                    .storage
                    .get(Namespace::Vector, &row_key)
                    .await?
                    .is_some();
                let bound = self
                    .vector_state
                    .vector_id_map
                    .lock_or_recover()
                    .node(&key, id)
                    .is_some();
                if stored || bound {
                    deletes.push(VectorSourceMutation::Delete {
                        document_id: id.clone(),
                        ordinal,
                    });
                }
            }
            if !deletes.is_empty() {
                group.push(key, deletes, false).await?;
            }
        }
        Ok(())
    }
}
