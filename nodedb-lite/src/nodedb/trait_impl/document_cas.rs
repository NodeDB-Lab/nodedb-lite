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

use crate::engine::crdt::engine::CrdtUnitWrite;
use crate::engine::document::history::ops::{is_bitemporal, versioned_get_current};
use crate::nodedb::LockExt;
use crate::nodedb::NodeDbLite;
use crate::nodedb::convert::{loro_fields, loro_value_to_document};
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

            let next_version = current_version
                .saturating_add(1)
                .max(1)
                .min(i64::MAX as u64);
            fields.insert(
                DOC_CAS_VERSION_FIELD.to_owned(),
                Value::Integer(next_version as i64),
            );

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
}
