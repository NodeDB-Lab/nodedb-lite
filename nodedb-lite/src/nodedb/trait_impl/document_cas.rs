// SPDX-License-Identifier: Apache-2.0

//! Optimistic concurrency (CAS) helpers for `NodeDbLite` document operations.
//!
//! Each document stores a monotonically increasing `u64` version in the
//! reserved [`DOC_CAS_VERSION_FIELD`] field. Reads strip the field so callers
//! never observe it, and writes strip any caller-supplied value before storing
//! the next version.

use nodedb_types::document::Document;
use nodedb_types::error::{NodeDbError, NodeDbResult};
use nodedb_types::value::Value;

#[cfg(feature = "sql")]
use crate::engine::crdt::engine::CrdtUnitWrite;
use crate::engine::document::history::ops::{is_bitemporal, versioned_get_current};
#[cfg(feature = "sql")]
use crate::nodedb::LockExt;
use crate::nodedb::NodeDbLite;
#[cfg(feature = "sql")]
use crate::nodedb::convert::loro_fields;
use crate::nodedb::convert::loro_value_to_document;
#[cfg(feature = "sql")]
use crate::query::document_ops::history_writes::HistoryWrite;
use crate::storage::engine::StorageEngine;

use super::document::{decoded_version_to_document, rls_admits_doc};

/// Reserved internal metadata field holding a document's CAS version.
pub(crate) const DOC_CAS_VERSION_FIELD: &str = "__nodedb_cas_version";

/// Remove [`DOC_CAS_VERSION_FIELD`] from `doc` without inspecting it.
pub(crate) fn strip_cas_version(doc: &mut Document) {
    doc.fields.remove(DOC_CAS_VERSION_FIELD);
}

/// Remove [`DOC_CAS_VERSION_FIELD`] from `doc` and return its version.
///
/// Older documents written before CAS versioning carry no field and default to `1`.
pub(crate) fn extract_cas_version(doc: &mut Document) -> u64 {
    match doc.fields.remove(DOC_CAS_VERSION_FIELD) {
        Some(Value::Integer(v)) if v > 0 => v as u64,
        _ => 1,
    }
}

/// Return the next monotonic CAS version, saturating at `i64::MAX`.
pub(crate) fn next_cas_version(current_version: u64) -> u64 {
    current_version
        .saturating_add(1)
        .max(1)
        .min(i64::MAX as u64)
}

/// Remove any caller-supplied [`DOC_CAS_VERSION_FIELD`] and store the next
/// monotonic version derived from `current_version`.
///
/// Returns the stored version.
pub(crate) fn apply_next_cas_version(
    fields: &mut std::collections::HashMap<String, Value>,
    current_version: u64,
) -> u64 {
    fields.remove(DOC_CAS_VERSION_FIELD);
    let next_version = next_cas_version(current_version);
    fields.insert(
        DOC_CAS_VERSION_FIELD.to_owned(),
        Value::Integer(next_version as i64),
    );
    next_version
}

impl<S: StorageEngine> NodeDbLite<S> {
    /// Read the current CAS version of `(collection, id)`, returning `0` when absent.
    pub(super) async fn read_current_cas_version(
        &self,
        collection: &str,
        id: &str,
    ) -> NodeDbResult<u64> {
        if is_bitemporal(&*self.storage, collection).await? {
            let version = versioned_get_current(&*self.storage, collection, id).await?;
            match version {
                Some(v) => {
                    let mut doc = decoded_version_to_document(id, &v).map_err(NodeDbError::from)?;
                    Ok(extract_cas_version(&mut doc))
                }
                None => Ok(0),
            }
        } else {
            let raw = {
                let crdt = crate::engine::crdt::crdt_view_for_collection(&self.crdt, collection)?;
                crdt.read_document(collection, id)
            };
            match raw {
                Some(value) => {
                    let mut doc = loro_value_to_document(id, &value).map_err(NodeDbError::from)?;
                    Ok(extract_cas_version(&mut doc))
                }
                None => Ok(0),
            }
        }
    }

    /// Read a document and its current CAS version (`>= 1`).
    ///
    /// Returns `Ok(None)` when the document is absent or hidden by RLS.
    pub(super) async fn document_get_with_version_impl(
        &self,
        collection: &str,
        id: &str,
    ) -> NodeDbResult<Option<(Document, u64)>> {
        if let Some(pin) = crate::storage::snapshot_scope::scoped_pin() {
            pin.check_collection(collection)?;
        }
        #[cfg(feature = "sql")]
        let rls = self
            .query_engine
            .rls_read_filters(collection)
            .map_err(NodeDbError::from)?;
        let doc = if is_bitemporal(&*self.storage, collection).await? {
            let version = versioned_get_current(&*self.storage, collection, id).await?;
            version
                .map(|v| decoded_version_to_document(id, &v))
                .transpose()
                .map_err(NodeDbError::from)?
        } else {
            let raw = {
                let crdt = crate::engine::crdt::crdt_view_for_collection(&self.crdt, collection)?;
                crdt.read_document(collection, id)
            };
            raw.map(|value| loro_value_to_document(id, &value))
                .transpose()
                .map_err(NodeDbError::from)?
        };
        let Some(mut doc) = doc else {
            return Ok(None);
        };
        let version = extract_cas_version(&mut doc);
        #[cfg(feature = "sql")]
        if !rls_admits_doc(&doc, &rls, &self.query_engine.crs_context()) {
            return Ok(None);
        }
        Ok(Some((doc, version)))
    }

    /// Atomically replace a document only if its current CAS version equals `expected_version`.
    ///
    /// `expected_version == 0` inserts only if the document is absent.
    pub(super) async fn document_put_if_version_impl(
        &self,
        collection: &str,
        doc: Document,
        expected_version: u64,
    ) -> NodeDbResult<bool> {
        self.document_put_versioned_impl(collection, doc, Some(expected_version))
            .await
    }

    /// Shared mutation path for `document_put_impl` and `document_put_if_version_impl`.
    ///
    /// Acquires `admit_mutation()` before reading the current version so the
    /// check-and-write is atomic.
    pub(super) async fn document_put_versioned_impl(
        &self,
        collection: &str,
        doc: Document,
        expected_version: Option<u64>,
    ) -> NodeDbResult<bool> {
        #[cfg(feature = "sql")]
        {
            self.check_document_put_pressure(false, "document put")?;
            let guard = self.fts_state.admit_mutation().await?;
            let result = async {
                let (doc_id, mut fields) =
                    crate::query::document_ops::unit::resolve_owned_document_identity(
                        &*self.storage,
                        collection,
                        doc,
                    )
                    .await?;
                // Never trust a caller-supplied version field.
                fields.remove(DOC_CAS_VERSION_FIELD);

                let current_version = self.read_current_cas_version(collection, &doc_id).await?;
                if let Some(expected) = expected_version {
                    if expected == 0 {
                        if current_version > 0 {
                            return Ok(false);
                        }
                    } else if current_version == 0 || current_version != expected {
                        return Ok(false);
                    }
                }

                apply_next_cas_version(&mut fields, current_version);

                let mut history =
                    HistoryWrite::begin(&self.query_engine, guard.permit(), collection).await?;
                let (prepared, inferred) = self
                    .query_engine
                    .prepare_document(collection, fields)
                    .await?;
                self.admit_document_put(collection, &doc_id, prepared.fields())
                    .await?;
                let fields = loro_fields(&prepared)?;
                {
                    let mut crdt = self.crdt.lock_or_recover();
                    history.apply_with_sync(
                        &mut crdt,
                        collection,
                        &[(&doc_id, CrdtUnitWrite::Upsert(&fields))],
                        self.should_sync_doc(collection, prepared.fields()),
                    )?;
                }
                // The put replaces the whole document, so the row is valid for all time.
                history
                    .record_with_inferred(&self.query_engine, collection, inferred)
                    .await?;

                Ok(true)
            }
            .await;
            guard.finish(result)
        }
        #[cfg(not(feature = "sql"))]
        {
            let _ = (collection, doc, expected_version);
            Err(crate::error::LiteError::EngineNotCompiled {
                engine: "sql",
                feature: "sql",
            }
            .into())
        }
    }
}

#[cfg(all(test, feature = "sql"))]
mod tests {
    use super::*;
    use crate::nodedb::trait_impl::document_batch::BatchItem;
    use crate::{LiteConfig, NodeDbLite, PagedbStorageMem};
    use nodedb_client::NodeDb;

    async fn open_test_db() -> std::sync::Arc<NodeDbLite<PagedbStorageMem>> {
        let storage = PagedbStorageMem::open_in_memory().await.unwrap();
        NodeDbLite::open_with_config(
            storage,
            LiteConfig {
                auto_flush_ms: 0,
                sync_enabled: false,
                ..LiteConfig::default()
            },
        )
        .await
        .unwrap()
    }

    fn doc_with_name(id: &str, name: &str) -> Document {
        let mut doc = Document::new(id);
        doc.set("name", Value::String(name.to_owned()));
        doc
    }

    #[test]
    fn next_cas_version_advances_and_saturates() {
        assert_eq!(next_cas_version(0), 1);
        assert_eq!(next_cas_version(1), 2);
        assert_eq!(next_cas_version(41), 42);
        assert_eq!(next_cas_version(i64::MAX as u64), i64::MAX as u64);
        assert_eq!(next_cas_version(u64::MAX), i64::MAX as u64);
    }

    #[test]
    fn apply_next_cas_version_strips_caller_value() {
        let mut fields = std::collections::HashMap::new();
        fields.insert(DOC_CAS_VERSION_FIELD.to_owned(), Value::Integer(999));
        let stored = apply_next_cas_version(&mut fields, 2);
        assert_eq!(stored, 3);
        assert_eq!(fields.get(DOC_CAS_VERSION_FIELD), Some(&Value::Integer(3)));
    }

    #[tokio::test]
    async fn txn_document_put_advances_cas_version_and_strips_field() {
        let db = open_test_db().await;

        let mut tx = db.begin();
        let mut d1 = doc_with_name("d1", "first");
        d1.set(DOC_CAS_VERSION_FIELD, Value::Integer(999));
        tx.document_put("docs", d1).await.unwrap();
        let staged = tx.document_get("docs", "d1").await.unwrap().unwrap();
        assert!(!staged.fields.contains_key(DOC_CAS_VERSION_FIELD));
        tx.commit().await.unwrap();

        let (doc, ver) = db
            .document_get_with_version("docs", "d1")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(ver, 1);
        assert!(!doc.fields.contains_key(DOC_CAS_VERSION_FIELD));

        let mut tx = db.begin();
        let mut d2 = doc_with_name("d1", "second");
        d2.set(DOC_CAS_VERSION_FIELD, Value::Integer(50));
        tx.document_put("docs", d2).await.unwrap();
        tx.commit().await.unwrap();

        let (doc, ver) = db
            .document_get_with_version("docs", "d1")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(ver, 2);
        assert!(!doc.fields.contains_key(DOC_CAS_VERSION_FIELD));
        assert!(
            !db.document_put_if_version("docs", doc_with_name("d1", "stale"), 1)
                .await
                .unwrap()
        );
        assert!(
            db.document_put_if_version("docs", doc_with_name("d1", "fresh"), 2)
                .await
                .unwrap()
        );
        let (_, ver) = db
            .document_get_with_version("docs", "d1")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(ver, 3);
    }

    #[tokio::test]
    async fn txn_double_put_and_rollback_handle_cas_version() {
        let db = open_test_db().await;

        // Double put on absent doc advances 0 -> 1 -> 2.
        let mut tx = db.begin();
        tx.document_put("docs", doc_with_name("d1", "a"))
            .await
            .unwrap();
        tx.document_put("docs", doc_with_name("d1", "b"))
            .await
            .unwrap();
        tx.commit().await.unwrap();
        let (_, ver) = db
            .document_get_with_version("docs", "d1")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(ver, 2);

        // Rolled back txn does not advance version.
        let mut tx = db.begin();
        tx.document_put("docs", doc_with_name("d1", "rolled_back"))
            .await
            .unwrap();
        tx.rollback().await.unwrap();
        let (doc, ver) = db
            .document_get_with_version("docs", "d1")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(ver, 2);
        assert_eq!(doc.fields.get("name"), Some(&Value::String("b".to_owned())));

        // Double put on existing doc advances 2 -> 3 -> 4.
        let mut tx = db.begin();
        tx.document_put("docs", doc_with_name("d1", "c"))
            .await
            .unwrap();
        tx.document_put("docs", doc_with_name("d1", "d"))
            .await
            .unwrap();
        tx.commit().await.unwrap();
        let (_, ver) = db
            .document_get_with_version("docs", "d1")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(ver, 4);

        // Delete then re-put in one txn restarts at 1.
        let mut tx = db.begin();
        tx.document_delete("docs", "d1").await.unwrap();
        tx.document_put("docs", doc_with_name("d1", "reborn"))
            .await
            .unwrap();
        tx.commit().await.unwrap();
        let (_, ver) = db
            .document_get_with_version("docs", "d1")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(ver, 1);
    }

    #[tokio::test]
    async fn document_put_with_vector_advances_cas_version() {
        let db = open_test_db().await;

        let mut d1 = doc_with_name("v1", "one");
        d1.set(DOC_CAS_VERSION_FIELD, Value::Integer(777));
        db.document_put_with_vector("docs", d1, "docs", "v1", &[1.0, 0.0])
            .await
            .unwrap();
        let (doc, ver) = db
            .document_get_with_version("docs", "v1")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(ver, 1);
        assert!(!doc.fields.contains_key(DOC_CAS_VERSION_FIELD));

        db.document_put_with_vector(
            "docs",
            doc_with_name("v1", "two"),
            "docs",
            "v1",
            &[0.0, 1.0],
        )
        .await
        .unwrap();
        let (_, ver) = db
            .document_get_with_version("docs", "v1")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(ver, 2);
        assert!(
            !db.document_put_if_version("docs", doc_with_name("v1", "stale"), 1)
                .await
                .unwrap()
        );

        let mut tx = db.begin();
        let mut d3 = doc_with_name("v1", "three");
        d3.set(DOC_CAS_VERSION_FIELD, Value::Integer(1));
        tx.document_put_with_vector("docs", d3, "docs", "v1", &[0.5, 0.5])
            .await
            .unwrap();
        tx.commit().await.unwrap();
        let (_, ver) = db
            .document_get_with_version("docs", "v1")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(ver, 3);
        assert!(
            !db.document_put_if_version("docs", doc_with_name("v1", "stale2"), 2)
                .await
                .unwrap()
        );
    }

    #[tokio::test]
    async fn batch_put_advances_cas_version_for_duplicates_and_existing() {
        let db = open_test_db().await;

        let mut first = doc_with_name("b1", "first");
        first.set(DOC_CAS_VERSION_FIELD, Value::Integer(555));
        let mut second = doc_with_name("b1", "second");
        second.set(DOC_CAS_VERSION_FIELD, Value::Integer(888));

        let items = [
            BatchItem {
                doc_collection: "docs",
                doc: first,
                vector_collection: "docs",
                id: "b1",
                embedding: Some(&[1.0, 0.0]),
            },
            BatchItem {
                doc_collection: "docs",
                doc: second,
                vector_collection: "docs",
                id: "b1",
                embedding: Some(&[0.0, 1.0]),
            },
        ];
        db.document_put_with_vector_batch_impl(&items)
            .await
            .unwrap();
        let (doc, ver) = db
            .document_get_with_version("docs", "b1")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(ver, 2);
        assert!(!doc.fields.contains_key(DOC_CAS_VERSION_FIELD));

        let update = [BatchItem {
            doc_collection: "docs",
            doc: doc_with_name("b1", "third"),
            vector_collection: "docs",
            id: "b1",
            embedding: None,
        }];
        db.document_put_with_vector_batch_impl(&update)
            .await
            .unwrap();
        let (_, ver) = db
            .document_get_with_version("docs", "b1")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(ver, 3);
        assert!(
            !db.document_put_if_version("docs", doc_with_name("b1", "stale"), 2)
                .await
                .unwrap()
        );
    }
}
