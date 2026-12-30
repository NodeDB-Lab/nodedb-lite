// SPDX-License-Identifier: Apache-2.0

//! The public sparse-vector API. Prepared document commits publish the
//! sparse changes of document writes with their native source. A public
//! insert or delete commits its own source row.

use nodedb_types::SparseVector;
use nodedb_types::error::{NodeDbError, NodeDbResult};

use crate::engine::sparse_vector::mutation::SparseStep;
use crate::nodedb::lock_ext::LockExt;
use crate::storage::engine::StorageEngine;

use super::types::NodeDbLite;

impl<S: StorageEngine> NodeDbLite<S> {
    /// Index a sparse vector under `(collection, field)`.
    ///
    /// `entries` are `(dimension, weight)` pairs; they are sorted, deduplicated
    /// and validated by [`SparseVector`]. Re-indexing the same `doc_id`
    /// replaces its postings rather than adding to them.
    ///
    /// The insert waits for write admission and commits its source row in
    /// one batch. The index takes the entry once the batch commits. A
    /// refused insert writes nothing and changes no index. A document write
    /// of the same `doc_id` replaces the entry.
    pub async fn sparse_insert(
        &self,
        collection: &str,
        field: &str,
        doc_id: &str,
        entries: &[(u32, f32)],
    ) -> NodeDbResult<()> {
        crate::nodedb::collection::check_user_collection(collection)?;
        self.require_writable("sparse_insert")?;
        let vector =
            SparseVector::from_entries(entries.to_vec()).map_err(NodeDbError::bad_request)?;
        let step = SparseStep::insert(collection, field, doc_id, vector);
        self.write_sparse_step(step).await.map(drop)
    }

    /// Remove a document from one `(collection, field)` sparse index.
    ///
    /// Returns `true` when the document was indexed. A read-only database
    /// refuses the delete.
    ///
    /// The delete waits for write admission and commits its source row in
    /// one batch. The index removes the entry once the batch commits. A
    /// delete of a document the index does not hold writes nothing.
    pub async fn sparse_delete(
        &self,
        collection: &str,
        field: &str,
        doc_id: &str,
    ) -> NodeDbResult<bool> {
        crate::nodedb::collection::check_user_collection(collection)?;
        self.require_writable("sparse_delete")?;
        let step = SparseStep::delete(collection, field, doc_id);
        self.write_sparse_step(step).await
    }

    /// Commit `step` as one sparse write under a new write admission.
    async fn write_sparse_step(&self, step: SparseStep) -> NodeDbResult<bool> {
        #[cfg(feature = "sql")]
        {
            let guard = self.fts_state.admit_mutation().await?;
            let result =
                crate::query::sparse_writes::write_sparse(&self.query_engine, guard.permit(), step)
                    .await;
            guard.finish(result).map_err(Into::into)
        }
        #[cfg(not(feature = "sql"))]
        {
            let _ = step;
            Err(crate::error::LiteError::EngineNotCompiled {
                engine: "sql",
                feature: "sql",
            }
            .into())
        }
    }

    /// Top-`k` documents in `(collection, field)` by sparse dot product.
    ///
    /// Results are `(doc_id, score)` ordered by score descending, ties broken
    /// by ascending stored id. Documents sharing no dimension with the query
    /// score zero and are excluded. A collection with no sparse index yields
    /// no hits rather than an error.
    ///
    /// A strict or columnar row answers its primary-key id, as a text search
    /// does. The index keys the row by its storage identity. An explicit
    /// entry whose id names no row answers that id.
    pub async fn sparse_search(
        &self,
        collection: &str,
        field: &str,
        query_entries: &[(u32, f32)],
        top_k: usize,
    ) -> NodeDbResult<Vec<(String, f32)>> {
        crate::nodedb::collection::check_user_collection(collection)?;
        self.fts_state.commits.check_readable()?;
        let scoped = crate::storage::snapshot_scope::scoped_pin();
        if let Some(pin) = &scoped {
            pin.check_collection(collection)?;
        }
        let query =
            SparseVector::from_entries(query_entries.to_vec()).map_err(NodeDbError::bad_request)?;
        let hits = {
            let manager = self.sparse_state.manager.lock_or_recover();
            match &scoped {
                Some(pin) => manager.search_at(collection, field, &query, top_k, pin.cut().ordinal),
                None => manager.search(collection, field, &query, top_k),
            }
        };
        #[cfg_attr(not(feature = "sql"), allow(unused_mut))]
        let (mut ids, scores): (Vec<String>, Vec<f32>) =
            hits.into_iter().map(|hit| (hit.doc_id, hit.score)).unzip();
        #[cfg(feature = "sql")]
        crate::query::text_index::publish_native_ids(&self.query_engine, collection, &mut ids)
            .await?;
        Ok(ids.into_iter().zip(scores).collect())
    }
}
