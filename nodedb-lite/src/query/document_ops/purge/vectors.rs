// SPDX-License-Identifier: Apache-2.0
//! The vector side of a purge or a delete: every index of the collection drops the document.

use nodedb_types::Namespace;

use crate::engine::vector::VectorIndexKey;
use crate::engine::vector::prepared_source::{PreparedVectorGroup, VectorSourceMutation};
use crate::error::LiteError;
use crate::nodedb::LockExt;
use crate::query::engine::LiteQueryEngine;
use crate::storage::engine::StorageEngine;

/// The vector indexes a removal touches.
pub(crate) struct RemovedVectors {
    /// Every configured index of the collection. Publication drops the
    /// document's spans in each, live and ended, so no cut reads its nodes
    /// and compaction removes them.
    pub(crate) configured: Vec<VectorIndexKey>,
    /// The indexes that held a source row or a binding of the document.
    pub(crate) held: Vec<VectorIndexKey>,
}

/// Stage the delete of `doc_id` from each vector index of `collection` that holds it.
///
/// Each delete removes the durable source row with the batch, and the live
/// binding at publication. The node's span ends at `ordinal`. The caller
/// holds the group's vector lease.
pub(crate) async fn stage_vector_removal<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    group: &mut PreparedVectorGroup<S>,
    collection: &str,
    doc_id: &str,
    ordinal: i64,
) -> Result<RemovedVectors, LiteError> {
    let configured = crate::query::physical_visitor::vector_direct::configured_buckets(
        &engine.vector_state,
        collection,
    )
    .await?;
    let mut held = Vec::new();
    for key in &configured {
        let row_key = crate::engine::vector::durable::layout::key(key, doc_id)?;
        let row = engine
            .storage
            .get(Namespace::Vector, &row_key)
            .await?
            .is_some();
        let bound = engine
            .vector_state
            .vector_id_map
            .lock_or_recover()
            .node(key, doc_id)
            .is_some();
        if !row && !bound {
            continue;
        }
        let delete = VectorSourceMutation::Delete {
            document_id: doc_id.to_owned(),
            ordinal,
        };
        group.push(key.clone(), vec![delete], false).await?;
        held.push(key.clone());
    }
    Ok(RemovedVectors { configured, held })
}

/// The outbound deletes that tell Origin to drop the document's vectors.
#[cfg(not(target_arch = "wasm32"))]
pub(crate) fn outbound_deletes(
    collection: &str,
    doc_id: &str,
    held: &[VectorIndexKey],
) -> Vec<crate::sync::outbound::vector::PendingVectorOperation> {
    held.iter()
        .map(|key| crate::query::vector_source::outbound_delete(collection, doc_id, key.field()))
        .collect()
}
