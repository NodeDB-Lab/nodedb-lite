// SPDX-License-Identifier: Apache-2.0
//! One storage commit that removes every trace of one schemaless document.

use crate::engine::fts::coordinator::TextMutationPermit;
#[cfg(feature = "vector")]
use crate::engine::vector::prepared_source::PreparedVectorGroup;
use crate::error::LiteError;
use crate::nodedb::LockExt;
use crate::query::document_ops::history_writes::HistoryWrite;
use crate::query::engine::LiteQueryEngine;
use crate::runtime::next_system_ordinal;
use crate::storage::engine::StorageEngine;

use super::derived::PurgeDerived;
use super::history::document_history_deletes;
use super::outcome::PurgeOutcome;
#[cfg(feature = "vector")]
use super::vectors::stage_vector_purge;

/// Purge document `id` of schemaless collection `collection` in one storage commit.
///
/// The commit removes the CRDT document as [`HistoryWrite::stage_purge`]
/// stages it, every history version and the latest-version pointer, the
/// secondary-index entries, the sparse vectors, the text with its history
/// and id mapping, and the vectors of every index with their durable rows.
/// Publication then drops the document's vector spans. The outbound queues
/// drop the entries that hold the document's values and never left the
/// device. With `sync`, they also queue deletes for Origin.
///
/// The caller holds text mutation admission outside any transaction block.
/// Locks follow the vector write order: the vector lease, then the history
/// guards, then the CRDT engine.
pub(crate) async fn purge_schemaless<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    permit: &TextMutationPermit,
    collection: &str,
    id: &str,
    sync: bool,
) -> Result<PurgeOutcome, LiteError> {
    #[cfg(feature = "vector")]
    let mut vectors = PreparedVectorGroup::begin(&engine.vector_state).await;
    let mut history = HistoryWrite::begin(engine, permit, collection).await?;
    let document = {
        let mut crdt = engine.crdt.lock_or_recover();
        history.stage_purge(&mut crdt, collection, id, sync)?
    };
    #[cfg(feature = "vector")]
    let purged = {
        let ordinal = next_system_ordinal(permit.ordinal_admission());
        stage_vector_purge(engine, &mut vectors, collection, id, ordinal).await?
    };
    let (history_writes, history_versions) =
        document_history_deletes(&*engine.storage, collection, id).await?;
    #[cfg(feature = "spatial")]
    let spatial_sources =
        crate::engine::spatial::source::document_deletes(&*engine.storage, collection, id).await?;
    #[cfg(not(feature = "spatial"))]
    let spatial_sources = Vec::new();
    let (derived, derived_writes, counts) = PurgeDerived::prepare(
        engine,
        collection,
        id,
        true,
        #[cfg(feature = "vector")]
        purged.configured,
        spatial_sources,
    )?;
    let mut source = history.prepare_without_derived(engine, collection)?;
    source.writes.extend(history_writes);
    source.writes.extend(derived_writes);
    #[cfg(not(target_arch = "wasm32"))]
    let outbound_entries = {
        let request = super::outbound::OutboundPurge {
            collection,
            doc_id: id,
            #[cfg(feature = "vector")]
            held: &purged.held,
            sync,
            text: counts.text,
        };
        super::outbound::stage_outbound_purge(engine, &mut source, request).await?
    };
    // Lite on wasm keeps no outbound queue.
    #[cfg(target_arch = "wasm32")]
    let outbound_entries = {
        let _ = sync;
        0
    };
    #[cfg(feature = "vector")]
    let vector_indexes = u64::try_from(purged.held.len()).unwrap_or(u64::MAX);
    #[cfg(not(feature = "vector"))]
    let vector_indexes = 0;
    let outcome = PurgeOutcome {
        document,
        history_versions,
        index_entries: counts.index_entries,
        vector_indexes,
        sparse_indexes: counts.sparse_indexes,
        spatial_entries: counts.spatial_entries,
        text: counts.text,
        view_rows: 0,
        outbound_entries,
        compaction: crate::storage::engine::CompactionOutcome::default(),
    };
    #[cfg(feature = "vector")]
    {
        let (vector_writes, sources, lease) = vectors.into_parts();
        source.writes.extend(vector_writes);
        source.retained_guards.push(Box::new(lease));
        source
            .with_publication((sources, derived))
            .execute()
            .await?;
    }
    #[cfg(not(feature = "vector"))]
    source.with_publication(derived).execute().await?;
    Ok(outcome)
}
