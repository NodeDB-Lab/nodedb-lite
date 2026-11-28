// SPDX-License-Identifier: Apache-2.0
//! One storage commit that removes every derived entry of one columnar row.

use std::sync::Arc;

use crate::engine::fts::coordinator::TextMutationPermit;
use crate::engine::vector::prepared_source::PreparedVectorGroup;
use crate::error::LiteError;
use crate::query::engine::LiteQueryEngine;
use crate::storage::engine::StorageEngine;
use crate::storage::source_commit::OwnedPreparedSource;

use super::derived::PurgeDerived;
use super::vectors::stage_vector_removal;

/// Remove every entry columnar row `doc_id` of `collection` derived, its
/// ended history included: its R-tree entries and spatial source rows, its
/// vector nodes and their spans, its text and its sparse entries.
///
/// The caller erases the row and its stored versions first. One batch under
/// `permit` commits the removals, and the live indexes change once it
/// commits. The vector lease is the only lease the purge takes.
pub(crate) async fn purge_columnar_derived<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    permit: &TextMutationPermit,
    collection: &str,
    doc_id: &str,
) -> Result<(), LiteError> {
    engine.fts_state.commits.check_available()?;
    let mut vectors = PreparedVectorGroup::begin(&engine.vector_state).await;
    let purged = stage_vector_removal(
        engine,
        &mut vectors,
        collection,
        doc_id,
        crate::runtime::next_system_ordinal(permit.ordinal_admission()),
    )
    .await?;
    let spatial_sources =
        crate::engine::spatial::source::document_deletes(&*engine.storage, collection, doc_id)
            .await?;
    let (derived, mut writes, _) = PurgeDerived::prepare(
        engine,
        collection,
        doc_id,
        false,
        purged.configured,
        spatial_sources,
    )?;
    let (vector_writes, sources, lease) = vectors.into_parts();
    writes.extend(vector_writes);
    OwnedPreparedSource {
        storage: Arc::clone(&engine.storage),
        registry: Arc::clone(&engine.fts_state.commits),
        writes,
        // The derived removals publish after the vector sources, so they
        // drop the spans the vector deletes end.
        publication: (sources, derived),
        #[cfg(not(target_arch = "wasm32"))]
        queues: Vec::new(),
        guards: vec![Box::new(lease)],
    }
    .execute_admitted(permit)
    .await
}
