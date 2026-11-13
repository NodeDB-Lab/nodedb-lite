// SPDX-License-Identifier: Apache-2.0

//! Strict statement staging through the shared owned source receipt.

use std::collections::BTreeMap;
use std::sync::Arc;

use nodedb_mem::{EngineId, ScopedMemory};
use nodedb_types::{DatabaseId, TenantId, result::QueryResult};
use tokio::sync::OwnedMutexGuard;

use crate::engine::fts::coordinator::TextMutationPermit;
use crate::engine::strict::prepared::{PreparedStrictUnit, StrictPutMode, public_row};
use crate::error::LiteError;
use crate::index::durable::{PreparedDurableRows, RowImage};
use crate::index::{IndexCatalog, IndexEngine};
use crate::query::assignments::{resolve_updates, resolve_updates_with_excluded};
use crate::query::engine::LiteQueryEngine;
use crate::query::text_index::prepare_strict_derived_publication;
use crate::storage::engine::StorageEngine;

use super::super::policy::DocumentWritePolicy;
use super::super::returning::prepare_result_ordered;
use super::super::source_commit::{OwnedSourceCommit, SourceCommitFinalizer};
use super::materialize::{StrictMaterializer, decode_fields};
use super::request::{DocumentMutation, DocumentTarget, DocumentWriteOptions};

struct StrictPublication {
    indexes: Arc<IndexCatalog>,
    candidate: PreparedDurableRows,
    _rows: OwnedMutexGuard<()>,
}

impl SourceCommitFinalizer for StrictPublication {
    fn commit(self: Box<Self>) {
        self.indexes.publish_durable_rows(self.candidate);
    }
    fn abandon(self: Box<Self>) {}
    fn abort(self: Box<Self>, error: LiteError) -> LiteError {
        error
    }
}

pub(super) async fn execute<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    permit: &TextMutationPermit,
    collection: &str,
    mutations: Vec<DocumentMutation>,
    options: DocumentWriteOptions<'_>,
    policy: DocumentWritePolicy,
) -> Result<QueryResult, LiteError> {
    engine.fts_state.commits.check_available()?;
    let build = engine.indexes.bitemporal_build.clone().read_owned().await;
    let ddl = engine.indexes.durable_ddl.clone().read_owned().await;
    let rows_guard = engine.indexes.durable_rows.clone().lock_owned().await;
    let mut source = PreparedStrictUnit::begin(Arc::clone(&engine.strict), collection)?;
    let schema = source.schema().clone();
    let materializer = StrictMaterializer::new(engine, &schema)?;
    let crs = engine.crs_context();
    let mut projected = Vec::new();
    for mutation in mutations {
        let target = mutation.target().clone();
        let change = match mutation {
            DocumentMutation::Delete { .. } => {
                source.delete(&materializer.key(&target, &source)?).await?
            }
            DocumentMutation::Update { updates, .. } => {
                let Some(previous) = source.read(&materializer.key(&target, &source)?).await?
                else {
                    continue;
                };
                let assigned = resolve_updates(&updates, &public_row(&schema, &previous), &crs)?;
                let values = materializer.update(&previous, assigned, &crs)?;
                source.put(&values, StrictPutMode::Update).await?
            }
            DocumentMutation::Upsert {
                body,
                on_conflict_updates,
                ..
            } => {
                let fields = decode_fields(&body)?;
                let excluded = materializer.insert(&target, fields.clone(), &crs)?;
                let key = source.key_from_row(&excluded)?;
                let previous = source.read(&key).await?;
                let values = if let Some(previous) = previous {
                    let assigned = if on_conflict_updates.is_empty() {
                        fields
                    } else {
                        resolve_updates_with_excluded(
                            &on_conflict_updates,
                            &public_row(&schema, &previous),
                            &public_row(&schema, &excluded),
                            &crs,
                        )?
                    };
                    materializer.update(&previous, assigned, &crs)?
                } else {
                    excluded
                };
                source.put(&values, StrictPutMode::Replace).await?
            }
            DocumentMutation::Put { body, .. } => {
                let values = materializer.insert(&target, decode_fields(&body)?, &crs)?;
                source.put(&values, StrictPutMode::Replace).await?
            }
            DocumentMutation::Insert {
                body, if_absent, ..
            } => {
                if if_absent
                    && !matches!(&target, DocumentTarget::Row)
                    && (matches!(&target, DocumentTarget::StrictKey(_))
                        || schema
                            .columns
                            .iter()
                            .filter(|column| column.primary_key)
                            .count()
                            == 1)
                {
                    let key = materializer.key(&target, &source)?;
                    if source.read(&key).await?.is_some() {
                        continue;
                    }
                }
                let values = materializer.insert(&target, decode_fields(&body)?, &crs)?;
                if if_absent && source.read(&source.key_from_row(&values)?).await?.is_some() {
                    continue;
                }
                source
                    .put(&values, StrictPutMode::Insert { if_absent })
                    .await?
            }
        };
        if let Some(change) = change
            && let Some(row) = change.after.as_ref().or(change.before.as_ref())
        {
            policy.admit(row, &crs)?;
            projected.push(row.clone());
        }
    }
    let affected = u64::try_from(projected.len()).map_err(|_| LiteError::ProgramLimitExceeded {
        detail: "strict mutation count exceeds u64".into(),
    })?;
    let public_columns = schema
        .columns
        .iter()
        .filter(|column| {
            !nodedb_types::columnar::schema::is_reserved_bitemporal_column(&column.name)
        })
        .map(|column| column.name.clone())
        .collect::<Vec<_>>();
    let result =
        prepare_result_ordered(engine, &projected, options, affected, &crs, &public_columns)?;
    drop(crs);
    if source.changes().is_empty() {
        return Ok(result);
    }
    source.check_owner(&engine.strict, &engine.storage, &engine.indexes)?;
    let final_rows: BTreeMap<_, _> = source
        .changes()
        .iter()
        .map(|change| (change.storage_id.clone(), change.clone()))
        .collect();
    let images = final_rows
        .values()
        .map(|change| RowImage {
            collection: collection.to_owned(),
            doc_id: change.storage_id.clone(),
            row: change.after.clone(),
        })
        .collect();
    let mut scalar = engine
        .indexes
        .prepare_durable_rows(
            IndexEngine::Strict,
            source.take_writes(),
            images,
            |collection, id| async move {
                let schema = engine
                    .strict
                    .schema(&collection)
                    .ok_or_else(|| LiteError::collection_not_found("strict", &collection))?;
                Ok(engine
                    .strict
                    .row_by_doc_id(&collection, &id)
                    .await?
                    .map(|values| public_row(&schema, &values)))
            },
        )
        .await?;
    let public_changes: Vec<_> = final_rows
        .values()
        .map(|change| (change.document_id.as_str(), change.after.clone()))
        .collect();
    // Raw strict writes do not enqueue automatic full-text sync entries.
    let mut derived = prepare_strict_derived_publication(
        engine,
        collection,
        &public_changes,
        source.ordinal(),
        false,
    )
    .await?;
    let mut writes = scalar.take_writes();
    writes.extend(derived.take_writes());
    source.check_owner(&engine.strict, &engine.storage, &engine.indexes)?;
    OwnedSourceCommit {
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
        derived: vec![derived],
        writes,
        permit: permit.clone(),
        guards: vec![build, ddl],
        finalizer: Some(Box::new(StrictPublication {
            indexes: Arc::clone(&engine.indexes),
            candidate: scalar,
            _rows: rows_guard,
        })),
    }
    .execute()
    .await?;
    Ok(result)
}
