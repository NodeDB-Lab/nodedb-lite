// SPDX-License-Identifier: Apache-2.0

//! Strict statements inside a transaction block.
//!
//! A block keeps one candidate per strict collection. Each statement
//! resumes it and extends it. The block's COMMIT publishes every candidate
//! in the block's one storage batch.

use std::collections::BTreeMap;
use std::sync::Arc;

use nodedb_mem::{EngineId, ScopedMemory};
use nodedb_types::result::QueryResult;
use nodedb_types::{DatabaseId, TenantId};
use tokio::sync::OwnedMutexGuard;

use crate::engine::fts::coordinator::TextMutationPermit;
#[cfg(feature = "fts")]
use crate::engine::fts::manager::TextStamp;
#[cfg(feature = "vector")]
use crate::engine::fts::ordinal_admission::OrdinalAdmission;
#[cfg(feature = "vector")]
use crate::engine::index_integration::has_vector_column;
use crate::engine::strict::prepared::{PreparedStrictUnit, StrictCandidate};
#[cfg(feature = "vector")]
use crate::engine::vector::prepared_source::{PreparedVectorGroup, vector_value};
use crate::error::LiteError;
use crate::index::IndexEngine;
#[cfg(all(feature = "columnar", feature = "vector"))]
use crate::query::columnar_ops::writes::RowDerived;
use crate::query::engine::LiteQueryEngine;
#[cfg(feature = "fts")]
use crate::query::text_index::prepare_strict_derived_with_removals;
use crate::query::txn::block::TxnBlock;
#[cfg(feature = "vector")]
use crate::query::txn::vector::FieldVectors;
use crate::storage::engine::StorageEngine;

use super::super::policy::{DocumentWritePolicy, RowWritePolicies};
use super::super::source_commit::OwnedSourceCommit;
use super::request::{DocumentMutation, DocumentWriteOptions};
use super::strict_commit::{
    StatementRow, StrictPublication, published_row, row_images, statement_rows,
};
#[cfg(all(feature = "columnar", feature = "vector"))]
use super::strict_derived::derived_ordinal;
#[cfg(any(feature = "vector", all(feature = "columnar", feature = "spatial")))]
use super::strict_derived::derives;
#[cfg(feature = "columnar")]
use super::strict_derived::{DerivedEntries, strict_derived};

/// The rows and policy of one strict statement.
pub(super) struct StrictStatement<'a> {
    pub(super) mutations: Vec<DocumentMutation>,
    pub(super) options: DocumentWriteOptions<'a>,
    pub(super) policy: DocumentWritePolicy,
    pub(super) row_policies: RowWritePolicies,
}

/// Stage one strict statement into `block`'s candidate for `collection`.
///
/// Primary-key checks read the candidate. Unique checks run against every
/// row the block staged in `collection`, so a violation fails this statement.
///
/// The R-tree steps of the statement's rows stage with the block's spatial
/// writes, in statement order, so a later `TRUNCATE` of the block drops
/// them. The block's COMMIT checks them against the live R-trees.
pub(super) async fn stage<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    permit: &TextMutationPermit,
    block: &TxnBlock,
    collection: &str,
    statement: StrictStatement<'_>,
) -> Result<QueryResult, LiteError> {
    let _schema = engine
        .strict
        .schema(collection)
        .ok_or_else(|| LiteError::collection_not_found("strict", collection))?;
    let mut state = block.state()?;
    state.begin_write(engine, permit).await?;
    // A VECTOR column stages its changes at COMMIT, under the block's lease.
    #[cfg(feature = "vector")]
    if has_vector_column(&_schema.columns) {
        state.hold_vector_lease(engine).await;
    }
    state.hold_index_rows(engine).await;
    let candidate = match state.strict.remove(collection) {
        Some(candidate) => candidate,
        None => PreparedStrictUnit::begin(
            Arc::clone(&engine.strict),
            permit.ordinal_admission(),
            collection,
        )?
        .into_candidate(),
    };
    let mut source = PreparedStrictUnit::resume(Arc::clone(&engine.strict), candidate);
    let mark = source.changes().len();
    let _ = mark;
    let projected = super::strict::apply(
        engine,
        &mut source,
        statement.mutations,
        &statement.policy,
        &statement.row_policies,
    )
    .await?;
    check_unique(engine, collection, &source).await?;
    // Each change of the statement starts from the image the candidate held,
    // so its steps move the entries the block's earlier steps left.
    // A collection without a GEOMETRY column copies no row image.
    #[cfg(all(feature = "columnar", feature = "spatial"))]
    let spatial = if derives(&source.schema().columns, DerivedEntries::Spatial) {
        strict_derived(
            &engine.crs_context(),
            collection,
            &source.schema().columns,
            &statement_rows(source.changes().get(mark..).unwrap_or_default()),
            DerivedEntries::Spatial,
            || source.ordinal(),
        )?
        .spatial
    } else {
        Vec::new()
    };
    let result =
        super::strict::statement_result(engine, source.schema(), &projected, statement.options)?;
    state
        .strict
        .insert(collection.to_owned(), source.into_candidate());
    #[cfg(all(feature = "columnar", feature = "spatial"))]
    state.spatial.extend(spatial);
    Ok(result)
}

/// Refuse `source` when a unique index forbids a row it staged.
///
/// The check plans the index entries of every staged row of the collection.
/// A conflict among them, or with a published row the block left alone,
/// fails it. Nothing it plans is kept.
async fn check_unique<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    collection: &str,
    source: &PreparedStrictUnit<S>,
) -> Result<(), LiteError> {
    let rows = statement_rows(source.changes());
    engine
        .indexes
        .prepare_durable_rows(
            IndexEngine::Strict,
            Vec::new(),
            row_images(collection, &rows),
            |collection, id| published_row(engine, collection, id),
        )
        .await
        .map(drop)
}

/// The strict part of a block's COMMIT.
pub(crate) enum BlockStrict<S: StorageEngine> {
    /// The owned commit of every changed strict row.
    Changed(Box<OwnedSourceCommit<S>>),
    /// No candidate changed a row. The row lock comes back unused.
    Unchanged(OwnedMutexGuard<()>),
}

/// The owned commit of every strict candidate of a block.
///
/// `rows` is the block's secondary-index row lock. The commit holds it until
/// the index catalog publishes the entries. With no changed row the lock
/// comes back, for the block's other parts to hold. Each changed VECTOR
/// column value stages its vector change into `vectors`.
pub(crate) async fn prepare_block_strict<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    permit: &TextMutationPermit,
    candidates: BTreeMap<String, StrictCandidate>,
    rows: OwnedMutexGuard<()>,
    #[cfg(feature = "vector")] vectors: Option<&mut PreparedVectorGroup<S>>,
) -> Result<BlockStrict<S>, LiteError> {
    prepare_block_strict_with_removals(
        engine,
        permit,
        candidates,
        rows,
        #[cfg(feature = "vector")]
        vectors,
        #[cfg(feature = "fts")]
        BTreeMap::new(),
    )
    .await
}

/// [`prepare_block_strict`] with additional collection text removals
/// (such as retired source document identities during conversion).
pub(crate) async fn prepare_block_strict_with_removals<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    permit: &TextMutationPermit,
    candidates: BTreeMap<String, StrictCandidate>,
    rows: OwnedMutexGuard<()>,
    #[cfg(feature = "vector")] mut vectors: Option<&mut PreparedVectorGroup<S>>,
    #[cfg(feature = "fts")] mut extra_text_removals: BTreeMap<String, Vec<(String, TextStamp)>>,
) -> Result<BlockStrict<S>, LiteError> {
    let mut writes = Vec::new();
    let mut images = Vec::new();
    let mut derived = Vec::new();
    for (collection, candidate) in candidates {
        let mut source = PreparedStrictUnit::resume(Arc::clone(&engine.strict), candidate);
        if source.changes().is_empty() {
            continue;
        }
        source.check_owner(&engine.strict, &engine.storage, &engine.indexes)?;
        let changed = statement_rows(source.changes());
        #[cfg(feature = "vector")]
        stage_vectors(
            engine,
            permit.ordinal_admission(),
            vectors.as_deref_mut(),
            &collection,
            &source,
            &changed,
        )
        .await?;
        images.extend(row_images(&collection, &changed));
        let public_changes: Vec<_> = changed
            .values()
            .map(|row| (row.document_id.as_str(), row.after.clone()))
            .collect();
        #[cfg(feature = "fts")]
        {
            let removals = extra_text_removals.remove(&collection).unwrap_or_default();
            let removal_refs: Vec<(&str, TextStamp)> =
                removals.iter().map(|(id, s)| (id.as_str(), *s)).collect();
            // Raw strict writes do not enqueue automatic full-text sync entries.
            derived.push(
                prepare_strict_derived_with_removals(
                    engine,
                    &collection,
                    &public_changes,
                    source.text_stamp(),
                    false,
                    &removal_refs,
                )
                .await?,
            );
        }
        #[cfg(not(feature = "fts"))]
        derived.push(
            crate::query::text_index::prepare_strict_derived_publication_no_fts(
                engine,
                &collection,
                &public_changes,
                source.ordinal(),
            )?,
        );
        writes.extend(source.take_writes());
    }
    if images.is_empty() {
        return Ok(BlockStrict::Unchanged(rows));
    }
    let mut scalar = engine
        .indexes
        .prepare_durable_rows(IndexEngine::Strict, writes, images, |collection, id| {
            published_row(engine, collection, id)
        })
        .await?;
    let mut writes = scalar.take_writes();
    for publication in &mut derived {
        writes.extend(publication.take_writes());
    }
    Ok(BlockStrict::Changed(Box::new(OwnedSourceCommit {
        publication: Some(()),
        retained_guards: Vec::new(),
        #[cfg(not(target_arch = "wasm32"))]
        native_queues: Vec::new(),
        storage: Arc::clone(&engine.storage),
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
        derived,
        writes,
        permit: permit.clone(),
        guards: Vec::new(),
        finalizer: Some(Box::new(StrictPublication::new(
            Arc::clone(&engine.indexes),
            scalar,
            rows,
        ))),
    })))
}

/// Stage the vector nodes each `changed` row of `collection` derives into
/// `vectors`.
///
/// A bitemporal collection versions its vectors at the candidate's ordinal.
#[cfg(feature = "vector")]
async fn stage_vectors<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    admission: OrdinalAdmission<'_>,
    vectors: Option<&mut PreparedVectorGroup<S>>,
    collection: &str,
    source: &PreparedStrictUnit<S>,
    changed: &BTreeMap<String, StatementRow>,
) -> Result<(), LiteError> {
    #[cfg(not(feature = "columnar"))]
    let _ = (engine, admission, vectors, collection, source, changed);
    #[cfg(feature = "columnar")]
    {
        let columns = &source.schema().columns;
        if !derives(columns, DerivedEntries::Vectors) {
            return Ok(());
        }
        // A write to a VECTOR column takes the block's vector lease when it stages.
        let Some(vectors) = vectors else {
            return Err(LiteError::Corrupted {
                detail: format!(
                    "strict collection '{collection}' staged a VECTOR column write without the \
                     block's vector lease"
                ),
            });
        };
        let nodes = strict_derived(
            &engine.crs_context(),
            collection,
            columns,
            changed,
            DerivedEntries::Vectors,
            || derived_ordinal(source, admission),
        )?
        .vectors;
        RowDerived::stage_vectors(&engine.vector_state, nodes, vectors).await
    }
    #[cfg(not(feature = "columnar"))]
    Ok(())
}

/// The final vector in VECTOR column `column` of each row `candidate` wrote.
/// `None` names a row the candidate deleted or whose vector it cleared.
///
/// `Ok(None)` when the collection has no VECTOR column `column`.
#[cfg(feature = "vector")]
pub(crate) fn staged_row_vectors<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    collection: &str,
    candidate: &StrictCandidate,
    column: &str,
) -> Result<Option<FieldVectors>, LiteError> {
    let source = PreparedStrictUnit::resume(Arc::clone(&engine.strict), candidate.clone());
    let Some(dim) = source
        .schema()
        .columns
        .iter()
        .find(|declared| declared.name == column)
        .and_then(|declared| match &declared.column_type {
            nodedb_types::columnar::ColumnType::Vector(dim) => Some(*dim as usize),
            _ => None,
        })
    else {
        return Ok(None);
    };
    let mut staged = BTreeMap::new();
    for row in statement_rows(source.changes()).into_values() {
        let vector = match &row.after {
            Some(nodedb_types::Value::Object(fields)) => match fields.get(column) {
                Some(value) => vector_value(collection, column, value, dim)?,
                None => None,
            },
            _ => None,
        };
        staged.insert(row.document_id, vector);
    }
    Ok(Some(staged))
}

/// The final image of each row `candidate` wrote, as an object keyed by
/// column name. `None` names a row the candidate deleted.
pub(crate) fn staged_row_images<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    candidate: &StrictCandidate,
) -> BTreeMap<String, Option<nodedb_types::Value>> {
    let source = PreparedStrictUnit::resume(Arc::clone(&engine.strict), candidate.clone());
    statement_rows(source.changes())
        .into_values()
        .map(|row| (row.document_id, row.after))
        .collect()
}
