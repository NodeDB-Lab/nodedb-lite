// SPDX-License-Identifier: Apache-2.0
//! `TRUNCATE` of a timeseries collection.

use std::sync::Arc;

use nodedb_types::result::QueryResult;

use crate::engine::columnar::{TruncateEnd, TruncateMode};
use crate::engine::fts::coordinator::TextMutationPermit;
use crate::engine::fts::{FtsState, manager::TextStamp};
use crate::error::LiteError;
use crate::nodedb::LockExt;
use crate::query::columnar_ops;
use crate::query::engine::LiteQueryEngine;
use crate::query::truncate::truncated;
use crate::storage::engine::StorageEngine;
use crate::storage::publish_hook::CommitId;
use crate::storage::publish_notes::PublishNotes;
use crate::storage::source_commit::PreparedSourcePublication;

/// Clear every sample of `collection`: the metric engine's memtable and
/// partitions, and, when the collection carries a columnar schema, its
/// columnar rows and segments. A collection only the metric engine has
/// seen (opaque ingest with no DDL) is cleared without error.
pub async fn truncate<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    collection: &str,
) -> Result<QueryResult, LiteError> {
    truncate_coordinated(engine, None, collection).await
}

/// [`truncate`] under `permit`. With no permit it takes write admission.
pub(crate) async fn truncate_coordinated<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    permit: Option<&TextMutationPermit>,
    collection: &str,
) -> Result<QueryResult, LiteError> {
    if let Some(permit) = permit {
        return truncate_admitted(engine, permit, collection).await;
    }
    let guard = engine.fts_state.admit_mutation().await?;
    let result = truncate_admitted(engine, guard.permit(), collection).await;
    guard.finish(result)
}

async fn truncate_admitted<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    permit: &TextMutationPermit,
    collection: &str,
) -> Result<QueryResult, LiteError> {
    let end = TruncateMode::Now.resolve(permit.ordinal_admission());
    truncate_source(engine, permit, collection, end).await?;
    Ok(truncated())
}

/// Commit both native source snapshots before publishing either candidate.
///
/// The clear of the collection's R-tree entries and of its sparse entries
/// commit in the same batch as the columnar rows and the columnar truncate
/// entry, or as the metric samples of a collection with no columnar schema.
/// The one batch commits under `permit`, marks the text checkpoint incomplete,
/// clears text overlays inside `at_publish`, and publishes the truncate's ordinal.
///
/// Fails with `Unsupported` for a truncate that erases the history of a
/// bitemporal collection with columnar sync attached. The refusal commits
/// nothing.
pub(in crate::query) async fn truncate_source<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    permit: &TextMutationPermit,
    collection: &str,
    end: TruncateEnd,
) -> Result<(), LiteError> {
    use crate::engine::sparse_vector::clear::PreparedSparseClear;
    use crate::engine::timeseries::engine::prepared::PreparedTimeseriesMutation;
    use crate::storage::source_commit::OwnedPreparedSource;
    let mut native = PreparedTimeseriesMutation::prepare(
        Arc::clone(&engine.timeseries),
        &engine.fts_state.commits,
    )
    .await?;
    native.candidate.truncate_collection(collection);
    let mut sparse =
        PreparedSparseClear::prepare(&engine.sparse_state, engine.storage.as_ref(), &[collection])
            .await?;
    let clear_text = ClearTextOverlays {
        fts: Arc::clone(&engine.fts_state),
        collection: collection.to_owned(),
        end,
    };
    let checkpoint_incomplete = crate::engine::fts::checkpoint::checkpoint_incomplete_op()?;
    if let Some(schema) = engine.columnar.schema(collection)? {
        // The leases come in the order a columnar row write takes them: the
        // collection's preparation lease, the vector lease, the columnar
        // queue lease, then the spatial queue leases. A block's COMMIT takes
        // the columnar queue lease before the spatial ones too.
        let (columnar, _, retired) = engine.columnar.prepare_truncate(collection, end).await?;
        let _retirement_lease = columnar.retain_lease();
        // Every current row ends, so its vector nodes leave in the batch. The
        // R-tree entries leave with the spatial clear.
        let ended = ended_rows(engine, collection, &schema.columns).await?;
        let derived = if ended.is_empty() {
            columnar_ops::writes::RowDerived::default()
        } else {
            let ordinal = match end.close_stamp() {
                Some(ordinal) => ordinal,
                None => crate::runtime::next_system_ordinal(permit.ordinal_admission()),
            };
            columnar_ops::writes::RowDerived::of_ended(
                &engine.crs_context(),
                collection,
                &schema.columns,
                &ended,
                ordinal,
            )?
        };
        // The vector lease follows the collection's preparation lease.
        let columnar_ops::writes::VectorParts {
            writes: vector_writes,
            sources: vector_sources,
            guards,
        } = columnar_ops::writes::RowDerived::vector_parts(&engine.vector_state, derived.vectors)
            .await?;
        // The truncate entry joins the batch that clears the rows.
        #[cfg(not(target_arch = "wasm32"))]
        let mut queues = engine
            .columnar
            .prepare_outbound(collection, &columnar, &[])
            .await?;
        let crate::query::spatial_ops::writes::PreparedClear {
            mutation: mut spatial,
            queues: spatial_queues,
        } = crate::query::spatial_ops::writes::prepare_clear(engine, permit, collection).await?;
        #[cfg(not(target_arch = "wasm32"))]
        queues.extend(spatial_queues);
        // Lite on wasm keeps no outbound queue.
        #[cfg(target_arch = "wasm32")]
        drop(spatial_queues);
        let mut writes = native.source_writes(Arc::clone(&engine.governor))?;
        writes.push(checkpoint_incomplete);
        writes.extend(columnar.source_writes(collection)?);
        writes.extend(spatial.take_writes()?);
        writes.extend(sparse.take_writes());
        writes.extend(vector_writes);
        OwnedPreparedSource {
            storage: Arc::clone(&engine.storage),
            registry: Arc::clone(&engine.fts_state.commits),
            writes,
            publication: (
                ((((native, columnar), spatial), sparse), vector_sources),
                clear_text,
            ),
            #[cfg(not(target_arch = "wasm32"))]
            queues,
            guards,
        }
        .execute_admitted(permit)
        .await?;
        engine
            .columnar
            .retire_truncated_segments(collection, &retired)
            .await?;
    } else {
        // The metric samples and the spatial and sparse clears commit in one batch.
        let crate::query::spatial_ops::writes::PreparedClear {
            mutation: mut spatial,
            queues,
        } = crate::query::spatial_ops::writes::prepare_clear(engine, permit, collection).await?;
        // Lite on wasm keeps no spatial outbound queue.
        #[cfg(target_arch = "wasm32")]
        drop(queues);
        engine.fts_state.commits.check_available()?;
        let mut writes = native.source_writes(Arc::clone(&engine.governor))?;
        writes.push(checkpoint_incomplete);
        writes.extend(spatial.take_writes()?);
        writes.extend(sparse.take_writes());
        OwnedPreparedSource {
            storage: Arc::clone(&engine.storage),
            registry: Arc::clone(&engine.fts_state.commits),
            writes,
            publication: (((native, spatial), sparse), clear_text),
            #[cfg(not(target_arch = "wasm32"))]
            queues,
            guards: Vec::new(),
        }
        .execute_admitted(permit)
        .await?;
    }
    Ok(())
}

/// Clears the text indexes of `collection` inside `at_publish`, before the reader
/// gate opens. A release error fences the store after the gate.
struct ClearTextOverlays {
    fts: Arc<FtsState>,
    collection: String,
    end: TruncateEnd,
}

impl PreparedSourcePublication for ClearTextOverlays {
    fn expose(self, _commit: CommitId) -> PublishNotes {
        let Self {
            fts,
            collection,
            end,
        } = self;
        let cleared = (|| {
            let mut manager = fts.manager.lock_or_recover();
            match end {
                TruncateEnd::CloseAt(ordinal) => {
                    manager.end_collection_text(&collection, TextStamp::transient(ordinal))?;
                    if manager.is_suspended(&collection) {
                        manager.drop_collection(&collection)?;
                        manager.ensure_declaration_indices()?;
                    }
                    Ok(())
                }
                TruncateEnd::Erase => manager
                    .remove_collection_postings(&collection)
                    .and_then(|()| manager.ensure_declaration_indices()),
            }
        })();
        let mut notes = PublishNotes::new();
        if let Err(error) = cleared {
            notes.after_gate(move || {
                fts.commits.fence(format!(
                    "a committed TRUNCATE could not clear or restore its text indexes: {error}"
                ));
            });
        }
        notes
    }

    fn abort(self, error: LiteError) -> LiteError {
        error
    }

    fn abandon(self) {}
}

/// Every current row of columnar collection `collection`, whose schema
/// columns are `columns`, with its storage id. A collection with no VECTOR
/// column derives no node, so it reads none.
pub(in crate::query) async fn ended_rows<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    collection: &str,
    columns: &[nodedb_types::columnar::ColumnDef],
) -> Result<Vec<(String, Vec<nodedb_types::Value>)>, LiteError> {
    if !crate::engine::index_integration::has_vector_column(columns) {
        return Ok(Vec::new());
    }
    engine
        .columnar
        .list_rows(collection)
        .await?
        .into_iter()
        .map(|row| Ok((engine.columnar.storage_id_for_row(collection, &row)?, row)))
        .collect()
}

#[cfg(test)]
#[path = "truncate_tests.rs"]
mod tests;
