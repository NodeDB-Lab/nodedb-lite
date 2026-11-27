//! Bulk update and delete by predicate (ScanFilter-based).
//!
//! Holds CRDT lock across scan+write to prevent concurrent modification
//! between the filter evaluation and the mutation application.

use std::collections::HashMap;

use nodedb_types::error::{NodeDbError, NodeDbResult};
use nodedb_types::value::Value;

use super::super::convert::loro_fields;
use super::super::{LockExt, NodeDbLite};
use super::reserved::check_user_collection;
use crate::engine::fts::manager::TextStamp;
use crate::error::LiteError;
use crate::runtime::next_system_ordinal;
use crate::storage::engine::StorageEngine;

impl<S: StorageEngine> NodeDbLite<S> {
    /// Bulk update documents matching a predicate.
    ///
    /// Scans all documents, evaluates `ScanFilter` predicates, and applies
    /// `updates` to matching documents — all under a single CRDT lock to
    /// prevent concurrent writes from being lost between scan and update.
    ///
    /// Returns the number of documents updated.
    pub fn bulk_update(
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
        // The update stores no document version, so its text keeps no history.
        let stamp = TextStamp::transient(next_system_ordinal(guard.ordinal_admission()));
        let crs = self.query_engine.crs_context();
        let result = (|| {
            // Single lock for scan + write: no gap for concurrent modifications.
            let mut crdt = self.crdt.lock_or_recover();
            let ids = crdt.list_ids(collection);

            let mut matching_ids = Vec::new();
            for id in ids {
                if let Some(loro_val) = crdt.read(collection, &id)
                    && matches_filters(filters, &id, &loro_val, &crs)?
                {
                    matching_ids.push(id);
                }
            }

            let update_fields: Vec<(&str, loro::LoroValue)> = loro_fields(updates)?;

            let mut count = 0u64;
            for id in &matching_ids {
                // A merge: fields the update does not name keep their values.
                crdt.set_fields(collection, id, &update_fields)
                    .map_err(NodeDbError::from)?;
                count += 1;
            }
            drop(crdt);

            // Update text index outside the CRDT lock (text index has its own lock).
            for id in &matching_ids {
                let crdt = self.crdt.lock_or_recover();
                if let Some(loro_val) = crdt.read(collection, id) {
                    let doc = crate::nodedb::convert::loro_value_to_document(id, &loro_val)?;
                    drop(crdt);
                    self.index_document_text(collection, id, &doc.fields, stamp)?;
                    self.index_document_sparse(collection, id, &doc.fields);
                }
            }

            Ok(count)
        })();
        guard.finish(result)
    }

    /// Bulk delete documents matching a predicate.
    ///
    /// Same single-lock pattern as `bulk_update`.
    /// Returns the number of documents deleted.
    pub fn bulk_delete(
        &self,
        collection: &str,
        filters: &[nodedb_query::ScanFilter],
    ) -> NodeDbResult<u64> {
        check_user_collection(collection)?;
        let guard = self
            .fts_state
            .try_admit_mutation("bulk_delete")
            .map_err(NodeDbError::from)?;
        // The delete stores no document version, so its text keeps no history.
        let stamp = TextStamp::transient(next_system_ordinal(guard.ordinal_admission()));
        let crs = self.query_engine.crs_context();
        let result = (|| {
            let mut crdt = self.crdt.lock_or_recover();
            let ids = crdt.list_ids(collection);

            let mut matching_ids = Vec::new();
            for id in ids {
                if let Some(loro_val) = crdt.read(collection, &id)
                    && matches_filters(filters, &id, &loro_val, &crs)?
                {
                    matching_ids.push(id);
                }
            }

            let mut count = 0u64;
            for id in &matching_ids {
                crdt.delete(collection, id)?;
                count += 1;
            }
            drop(crdt);

            for id in &matching_ids {
                self.remove_document_text(collection, id, stamp)?;
                self.remove_document_sparse(collection, id);
            }

            Ok(count)
        })();
        guard.finish(result)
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
        let result = db.bulk_update("docs", &[], &updates);
        assert!(result.is_err());
        assert_eq!(
            db.crdt.lock_or_recover().read_field("docs", "a", "value"),
            Some(loro::LoroValue::I64(1))
        );
        assert!(db.fts_state.checkpoint_trusted());
        drop(permit);
        assert_eq!(db.bulk_update("docs", &[], &updates).unwrap(), 1);
    }
}
