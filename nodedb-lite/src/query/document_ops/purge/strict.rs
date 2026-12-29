// SPDX-License-Identifier: Apache-2.0
//! One storage commit that removes every trace of one strict row.

use std::sync::Arc;

use nodedb_mem::{EngineId, ScopedMemory};
use nodedb_types::columnar::{ColumnType, StrictSchema};
use nodedb_types::{DatabaseId, TenantId, Value};
use tokio::sync::OwnedMutexGuard;

use crate::engine::fts::coordinator::TextMutationPermit;
use crate::engine::strict::prepared::PreparedStrictUnit;
#[cfg(feature = "vector")]
use crate::engine::vector::prepared_source::PreparedVectorGroup;
use crate::error::LiteError;
use crate::index::durable::{PreparedDurableRows, RowImage};
use crate::index::{IndexCatalog, IndexEngine};
use crate::query::engine::LiteQueryEngine;
use crate::storage::engine::StorageEngine;

use super::super::source_commit::{OwnedSourceCommit, SourceCommitFinalizer};
use super::derived::PurgeDerived;
use super::outcome::PurgeOutcome;
#[cfg(feature = "vector")]
use super::vectors::stage_vector_purge;
use crate::storage::publish_hook::CommitId;
use crate::storage::publish_notes::PublishNotes;

/// The removed index entries of a strict purge, published once its batch commits.
struct DurableRowsPublication {
    indexes: Arc<IndexCatalog>,
    candidate: PreparedDurableRows,
    _rows: OwnedMutexGuard<()>,
}

impl SourceCommitFinalizer for DurableRowsPublication {
    /// The row lease drops after the gate.
    fn expose(self: Box<Self>, _commit: CommitId) -> PublishNotes {
        let this = *self;
        this.indexes.publish_durable_rows(this.candidate);
        let mut notes = PublishNotes::new();
        notes.defer_drop(this._rows);
        notes
    }
    fn abandon(self: Box<Self>) {}
    fn abort(self: Box<Self>, error: LiteError) -> LiteError {
        error
    }
}

/// Purge the row of strict collection `collection` whose primary key is `id`.
///
/// One storage commit removes the row, every stored history version of it,
/// its secondary-index entries, its sparse vectors, its text with its
/// history and id mapping, and its VECTOR column sources. Publication then
/// drops the row's vector spans. Returns what was removed and the primary
/// key, which the caller erases from the materialized views.
///
/// The caller holds text mutation admission outside any transaction block.
/// Locks follow the strict write order: the vector lease, then the index
/// guards, then the strict candidate.
pub(crate) async fn purge_strict<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    permit: &TextMutationPermit,
    collection: &str,
    id: &str,
) -> Result<(PurgeOutcome, Value), LiteError> {
    if engine.txn_blocks.block_for(permit).is_some() {
        return Err(crate::error::TxnError::NotInTransactionBlock {
            statement: format!("a purge of a row of '{collection}'"),
        }
        .into());
    }
    engine.fts_state.commits.check_available()?;
    let schema = engine
        .strict
        .schema(collection)
        .ok_or_else(|| LiteError::collection_not_found("strict", collection))?;
    let pk = primary_key(&schema, collection, id)?;
    #[cfg(feature = "vector")]
    let mut vectors = PreparedVectorGroup::begin(&engine.vector_state).await;
    let build = Arc::clone(&engine.indexes.bitemporal_build)
        .read_owned()
        .await;
    let ddl = Arc::clone(&engine.indexes.durable_ddl).read_owned().await;
    let rows = Arc::clone(&engine.indexes.durable_rows).lock_owned().await;
    let mut source = PreparedStrictUnit::begin(
        Arc::clone(&engine.strict),
        permit.ordinal_admission(),
        collection,
    )?;
    let key = source.key_from_value(&pk)?;
    let doc_id = key.storage_id()?;
    let (removed, history_versions) = source.purge(&key).await?;
    source.check_owner(&engine.strict, &engine.storage, &engine.indexes)?;
    let images = vec![RowImage {
        collection: collection.to_owned(),
        doc_id: doc_id.clone(),
        row: None,
    }];
    // A removal plans no unique check, so no stored row is read.
    let mut scalar = engine
        .indexes
        .prepare_durable_rows(
            IndexEngine::Strict,
            source.take_writes(),
            images,
            |_collection: String, _id: String| {
                std::future::ready(Ok::<Option<Value>, LiteError>(None))
            },
        )
        .await?;
    #[cfg(feature = "vector")]
    let purged = stage_vector_purge(
        engine,
        &mut vectors,
        collection,
        &doc_id,
        crate::runtime::next_system_ordinal(permit.ordinal_admission()),
    )
    .await?;
    #[cfg(feature = "spatial")]
    let spatial_sources =
        crate::engine::spatial::source::document_deletes(&*engine.storage, collection, &doc_id)
            .await?;
    #[cfg(not(feature = "spatial"))]
    let spatial_sources = Vec::new();
    let (derived, derived_writes, counts) = PurgeDerived::prepare(
        engine,
        collection,
        &doc_id,
        false,
        #[cfg(feature = "vector")]
        purged.configured,
        spatial_sources,
    )?;
    #[cfg(feature = "vector")]
    let vector_indexes = u64::try_from(purged.held.len()).unwrap_or(u64::MAX);
    #[cfg(not(feature = "vector"))]
    let vector_indexes = 0;
    let outcome = PurgeOutcome {
        document: removed.is_some(),
        history_versions,
        index_entries: scalar.removed_entries(),
        vector_indexes,
        sparse_indexes: counts.sparse_indexes,
        spatial_entries: counts.spatial_entries,
        text: counts.text,
        view_rows: 0,
        outbound_entries: 0,
        compaction: crate::storage::engine::CompactionOutcome::default(),
    };
    let mut writes = scalar.take_writes();
    writes.extend(derived_writes);
    #[cfg(feature = "vector")]
    let (vector_writes, sources, lease) = vectors.into_parts();
    #[cfg(feature = "vector")]
    writes.extend(vector_writes);
    source.check_owner(&engine.strict, &engine.storage, &engine.indexes)?;
    #[cfg(feature = "vector")]
    let publication = Some((sources, derived));
    #[cfg(not(feature = "vector"))]
    let publication = Some(derived);
    #[cfg(feature = "vector")]
    let retained_guards: Vec<Box<dyn Send>> = vec![Box::new(lease)];
    #[cfg(not(feature = "vector"))]
    let retained_guards: Vec<Box<dyn Send>> = Vec::new();
    OwnedSourceCommit {
        publication,
        retained_guards,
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
        derived: Vec::new(),
        writes,
        permit: permit.clone(),
        guards: vec![build, ddl],
        finalizer: Some(Box::new(DurableRowsPublication {
            indexes: Arc::clone(&engine.indexes),
            candidate: scalar,
            _rows: rows,
        })),
    }
    .execute()
    .await?;
    Ok((outcome, pk))
}

/// The primary key `id` names in strict collection `collection`.
///
/// `id` is the key's text. An `INT64` key column parses it as an integer.
/// Any other key column takes the text, and the key codec checks its type.
/// A composite key is refused, as one text names no tuple of cells.
fn primary_key(schema: &StrictSchema, collection: &str, id: &str) -> Result<Value, LiteError> {
    let mut keys = schema.columns.iter().filter(|column| column.primary_key);
    let (Some(column), None) = (keys.next(), keys.next()) else {
        return Err(LiteError::BadRequest {
            detail: format!(
                "document_purge names a strict row by one primary-key column, and '{collection}' has none or several. Name the row by its single key column"
            ),
        });
    };
    if matches!(column.column_type, ColumnType::Int64) {
        let value = id.parse::<i64>().map_err(|_| LiteError::BadRequest {
            detail: format!(
                "primary key '{id}' of '{collection}' is not an INT64 for column '{}'. Supply the key as decimal digits",
                column.name
            ),
        })?;
        return Ok(Value::Integer(value));
    }
    Ok(Value::String(id.to_owned()))
}

#[cfg(test)]
mod tests {
    use nodedb_types::Value;
    use nodedb_types::columnar::{ColumnDef, ColumnType, StrictSchema};

    use super::primary_key;

    fn schema(columns: Vec<ColumnDef>) -> StrictSchema {
        StrictSchema::new(columns).expect("schema")
    }

    #[test]
    fn an_integer_key_parses_its_text() {
        let schema = schema(vec![
            ColumnDef::required("id", ColumnType::Int64).with_primary_key(),
            ColumnDef::nullable("name", ColumnType::String),
        ]);
        assert_eq!(
            primary_key(&schema, "t", "42").ok(),
            Some(Value::Integer(42))
        );
        assert!(primary_key(&schema, "t", "forty-two").is_err());
    }

    #[test]
    fn a_text_key_takes_the_text() {
        let schema = schema(vec![
            ColumnDef::required("id", ColumnType::String).with_primary_key(),
        ]);
        assert_eq!(
            primary_key(&schema, "t", "a").ok(),
            Some(Value::String("a".into()))
        );
    }
}
