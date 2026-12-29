// SPDX-License-Identifier: Apache-2.0

//! List document IDs of a collection without invoking the SQL planner.

use nodedb_types::error::{NodeDbError, NodeDbResult};

use crate::engine::document::history::ops::{is_bitemporal, scan_live_documents};
use crate::nodedb::NodeDbLite;
use crate::nodedb::convert::{decode_document_fields, loro_value_to_document};
use crate::nodedb::trait_impl::{DOC_CAS_VERSION_FIELD, rls_admits_doc};
use crate::storage::engine::StorageEngine;

impl<S: StorageEngine> NodeDbLite<S> {
    /// Return the IDs of the current documents in `collection`, in ascending
    /// byte order. Starts strictly after `after` and returns at most `limit`
    /// IDs. Does not reach the SQL planner.
    ///
    /// - Returns an error for reserved internal collection names.
    /// - Returns `collection_not_found` when `collection` does not exist.
    /// - For bitemporal collections, returns live current documents only.
    /// - Applies active RLS read filters.
    pub async fn document_ids(
        &self,
        collection: &str,
        after: Option<&str>,
        limit: usize,
    ) -> NodeDbResult<Vec<String>> {
        crate::nodedb::collection::check_user_collection(collection)?;
        if let Some(pin) = crate::storage::snapshot_scope::scoped_pin() {
            pin.check_collection(collection)?;
        }
        let bitemporal = is_bitemporal(&*self.storage, collection).await?;
        let in_crdt = {
            let crdt = crate::engine::crdt::crdt_view_for_collection(&self.crdt, collection)?;
            crdt.collection_names()
                .iter()
                .any(|name| name == collection)
        };
        if !bitemporal && !in_crdt {
            return Err(NodeDbError::collection_not_found(collection));
        }
        if limit == 0 {
            return Ok(Vec::new());
        }
        #[cfg(feature = "sql")]
        let rls = self
            .query_engine
            .rls_read_filters(collection)
            .map_err(NodeDbError::from)?;
        #[cfg(feature = "sql")]
        let crs = self.query_engine.crs_context();
        let after_bytes = after.map(str::as_bytes);

        if bitemporal {
            let mut live = scan_live_documents(&*self.storage, collection).await?;
            live.sort_unstable_by(|(a, _), (b, _)| a.as_bytes().cmp(b.as_bytes()));
            let mut out = Vec::with_capacity(limit.min(live.len()));
            for (id, body) in live {
                if after_bytes.is_some_and(|cursor| id.as_bytes() <= cursor) {
                    continue;
                }
                #[cfg(feature = "sql")]
                if !rls.is_empty() {
                    let mut fields = decode_document_fields(&body)
                        .map_err(|e| NodeDbError::serialization("msgpack", e.to_string()))?;
                    fields.remove(DOC_CAS_VERSION_FIELD);
                    let doc = nodedb_types::document::Document {
                        id: id.clone(),
                        fields,
                    };
                    if !rls_admits_doc(&doc, &rls, &crs) {
                        continue;
                    }
                }
                #[cfg(not(feature = "sql"))]
                let _ = &body;
                out.push(id);
                if out.len() >= limit {
                    break;
                }
            }
            return Ok(out);
        }

        let crdt = crate::engine::crdt::crdt_view_for_collection(&self.crdt, collection)?;
        let mut ids = crdt.list_ids(collection);
        ids.sort_unstable_by(|a, b| a.as_bytes().cmp(b.as_bytes()));
        let mut out = Vec::with_capacity(limit.min(ids.len()));
        for id in ids {
            if after_bytes.is_some_and(|cursor| id.as_bytes() <= cursor) {
                continue;
            }
            #[cfg(feature = "sql")]
            if !rls.is_empty() {
                let Some(value) = crdt.read_document(collection, &id) else {
                    continue;
                };
                let mut doc = loro_value_to_document(&id, &value).map_err(NodeDbError::from)?;
                doc.fields.remove(DOC_CAS_VERSION_FIELD);
                if !rls_admits_doc(&doc, &rls, &crs) {
                    continue;
                }
            }
            out.push(id);
            if out.len() >= limit {
                break;
            }
        }
        Ok(out)
    }
}

#[cfg(test)]
mod tests {
    use nodedb_client::NodeDb;
    use nodedb_types::document::Document;
    use nodedb_types::value::Value;

    use crate::{NodeDbLite, PagedbStorageMem};

    #[tokio::test]
    async fn document_ids_paginates_in_byte_order_and_checks_errors() {
        let db = NodeDbLite::open(PagedbStorageMem::open_in_memory().await.unwrap())
            .await
            .unwrap();
        assert!(db.document_ids("missing", None, 10).await.is_err());
        assert!(db.document_ids("__internal", None, 10).await.is_err());

        for id in ["c", "a", "b", "d"] {
            let mut doc = Document::new(id);
            doc.set("v", Value::String(id.into()));
            db.document_put("docs", doc).await.unwrap();
        }
        assert_eq!(
            db.document_ids("docs", None, 2).await.unwrap(),
            vec!["a", "b"]
        );
        assert_eq!(
            db.document_ids("docs", Some("b"), 10).await.unwrap(),
            vec!["c", "d"]
        );
        assert!(db.document_ids("docs", None, 0).await.unwrap().is_empty());

        db.document_delete("docs", "b").await.unwrap();
        assert_eq!(
            db.document_ids("docs", None, 10).await.unwrap(),
            vec!["a", "c", "d"]
        );
    }

    #[tokio::test]
    async fn document_ids_bitemporal_returns_live_current_only() {
        let db = NodeDbLite::open(PagedbStorageMem::open_in_memory().await.unwrap())
            .await
            .unwrap();
        db.execute_sql("CREATE COLLECTION bdocs WITH (bitemporal = true)", &[])
            .await
            .unwrap();
        assert!(db.document_ids("bdocs", None, 10).await.unwrap().is_empty());
        for id in ["k2", "k1", "k3"] {
            let mut doc = Document::new(id);
            doc.set("v", Value::Integer(1));
            db.document_put("bdocs", doc).await.unwrap();
        }
        db.document_delete("bdocs", "k2").await.unwrap();
        assert_eq!(
            db.document_ids("bdocs", None, 10).await.unwrap(),
            vec!["k1", "k3"]
        );
    }
}
