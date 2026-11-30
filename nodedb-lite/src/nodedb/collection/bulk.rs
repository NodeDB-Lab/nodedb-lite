//! Bulk update and delete by predicate (ScanFilter-based).
//!
//! The scan and the write run under one write admission, so no other write
//! lands between the filter evaluation and the mutation. The matched rows
//! commit through the document write unit, with their history versions and
//! derived entries, before the live documents change.

use std::collections::HashMap;

use nodedb_physical::physical_plan::{UpdateValue, ValidTimeChange};
use nodedb_types::error::{NodeDbError, NodeDbResult};
use nodedb_types::value::Value;

use super::super::NodeDbLite;
use super::reserved::check_user_collection;
use crate::error::LiteError;
use crate::query::document_ops::unit::{
    DocumentMutation, DocumentTarget, DocumentWriteOptions, execute_admitted,
};
use crate::storage::engine::StorageEngine;

impl<S: StorageEngine> NodeDbLite<S> {
    /// Bulk update documents matching a predicate.
    ///
    /// Scans all documents, evaluates `ScanFilter` predicates, and merges
    /// `updates` into the matching documents: fields the update does not
    /// name keep their values. A busy write admission refuses the call with
    /// `Backpressure` and changes nothing.
    ///
    /// Returns the number of documents updated.
    pub async fn bulk_update(
        &self,
        collection: &str,
        filters: &[nodedb_query::ScanFilter],
        updates: &HashMap<String, Value>,
    ) -> NodeDbResult<u64> {
        check_user_collection(collection)?;
        let guard = self
            .fts_state
            .try_admit_mutation("bulk_update")
            .map_err(NodeDbError::from)?;
        let result = async {
            let updates = updates
                .iter()
                .map(|(name, value)| {
                    let bytes =
                        zerompk::to_msgpack_vec(value).map_err(|e| LiteError::Serialization {
                            detail: format!("encode bulk update field '{name}': {e}"),
                        })?;
                    Ok((name.clone(), UpdateValue::Literal(bytes)))
                })
                .collect::<Result<Vec<_>, LiteError>>()?;
            let mutations = self
                .matching_ids(collection, filters)?
                .into_iter()
                .map(|id| DocumentMutation::Update {
                    id: DocumentTarget::DocumentId(id),
                    updates: updates.clone(),
                    valid_time: ValidTimeChange::default(),
                })
                .collect();
            self.commit_bulk(guard.permit(), collection, mutations, "UPDATE")
                .await
        }
        .await;
        guard.finish(result)
    }

    /// Bulk delete documents matching a predicate.
    ///
    /// Same admission and commit as `bulk_update`.
    /// Returns the number of documents deleted.
    pub async fn bulk_delete(
        &self,
        collection: &str,
        filters: &[nodedb_query::ScanFilter],
    ) -> NodeDbResult<u64> {
        check_user_collection(collection)?;
        let guard = self
            .fts_state
            .try_admit_mutation("bulk_delete")
            .map_err(NodeDbError::from)?;
        let result = async {
            let mutations = self
                .matching_ids(collection, filters)?
                .into_iter()
                .map(|id| DocumentMutation::Delete {
                    id: DocumentTarget::DocumentId(id),
                })
                .collect();
            self.commit_bulk(guard.permit(), collection, mutations, "DELETE")
                .await
        }
        .await;
        guard.finish(result)
    }

    /// The ids of the documents of `collection` that pass every filter.
    fn matching_ids(
        &self,
        collection: &str,
        filters: &[nodedb_query::ScanFilter],
    ) -> NodeDbResult<Vec<String>> {
        let crs = self.query_engine.crs_context();
        let crdt = crate::engine::crdt::crdt_view_for_collection(&self.crdt, collection)?;
        let mut matching = Vec::new();
        for id in crdt.list_ids(collection) {
            if let Some(row) = crdt.read(collection, &id)
                && matches_filters(filters, &id, &row, &crs)?
            {
                matching.push(id);
            }
        }
        Ok(matching)
    }

    /// Commit `mutations` of `collection` in one source transaction under
    /// `permit`. Returns the number of documents changed.
    async fn commit_bulk(
        &self,
        permit: &crate::engine::fts::coordinator::TextMutationPermit,
        collection: &str,
        mutations: Vec<DocumentMutation>,
        command: &'static str,
    ) -> NodeDbResult<u64> {
        if mutations.is_empty() {
            return Ok(0);
        }
        let result = execute_admitted(
            &self.query_engine,
            permit,
            collection,
            mutations,
            DocumentWriteOptions::local(command),
        )
        .await?;
        Ok(result.rows_affected)
    }
}

/// Whether the Loro row `row` of `id` passes every filter of `filters`. The
/// row is filtered as its typed MessagePack fields, so a decimal or a UUID
/// compares with its type.
fn matches_filters(
    filters: &[nodedb_query::ScanFilter],
    id: &str,
    row: &loro::LoroValue,
    crs: &nodedb_crs::CrsContext<'_>,
) -> Result<bool, LiteError> {
    if filters.is_empty() {
        return Ok(true);
    }
    let doc = crate::nodedb::convert::loro_value_to_document(id, row)?;
    let msgpack = crate::nodedb::convert::document_to_msgpack(&doc)?;
    Ok(nodedb_query::ScanFilter::all_match_binary(
        filters, &msgpack, crs,
    )?)
}

#[cfg(test)]
mod tests {
    use crate::nodedb::LockExt;
    use crate::{LiteConfig, NodeDbLite, PagedbStorageMem};
    use nodedb_types::value::Value;
    use std::collections::HashMap;

    #[tokio::test]
    async fn busy_bulk_update_preserves_source_and_checkpoint_trust() {
        let storage = PagedbStorageMem::open_in_memory().await.unwrap();
        let db = NodeDbLite::open_with_config(
            storage,
            LiteConfig {
                auto_flush_ms: 0,
                sync_enabled: false,
                ..LiteConfig::default()
            },
        )
        .await
        .unwrap();
        db.crdt
            .lock_or_recover()
            .upsert("docs", "a", &[("value", loro::LoroValue::I64(1))])
            .unwrap();
        db.fts_state.mark_checkpoint_trusted();
        let permit = db.fts_state.admit_exclusive().await.unwrap();
        let updates = HashMap::from([("value".into(), Value::Integer(2))]);
        let result = db.bulk_update("docs", &[], &updates).await;
        assert!(result.is_err());
        assert_eq!(
            db.crdt.lock_or_recover().read_field("docs", "a", "value"),
            Some(loro::LoroValue::I64(1))
        );
        assert!(db.fts_state.checkpoint_trusted());
        drop(permit);
        assert_eq!(db.bulk_update("docs", &[], &updates).await.unwrap(), 1);
    }
}
