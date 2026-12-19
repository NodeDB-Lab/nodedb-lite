// SPDX-License-Identifier: Apache-2.0

//! Document engine helpers for `NodeDbLite`.
//!
//! Read-path strategy for bitemporal collections (mirrors Origin's choice in
//! `nodedb/src/engine/document/store/engine/get.rs:10-28`):
//!
//! **Option A — switch the read path entirely.**  When a collection is
//! bitemporal, `document_get` reads from `versioned_get_current` (the history
//! table) rather than the CRDT store.  The CRDT store still receives the write
//! via `document_put` so that sync and current-state access both work, but for
//! bitemporal collections the history table is authoritative for reads and
//! `document_delete` appends a tombstone and removes the current CRDT row.

use nodedb_sql::types::ValidInterval;
use nodedb_sql::valid_time::ValidTimeWriteError;
use nodedb_types::columnar::schema::TS_VALID_FROM;
use nodedb_types::document::Document;
use nodedb_types::error::{NodeDbError, NodeDbResult};

use crate::engine::crdt::engine::CrdtUnitWrite;
use crate::engine::document::history::ops::{
    is_bitemporal, versioned_get_as_of, versioned_get_current,
};
use std::sync::Arc;

use crate::engine::vector::prepared_source::PreparedVectorGroup;
use crate::query::document_ops::history_writes::HistoryWrite;
#[cfg(not(target_arch = "wasm32"))]
use crate::query::document_ops::purge::outbound_deletes;
use crate::query::document_ops::purge::stage_vector_removal;
use crate::runtime::next_system_ordinal;
// Note: versioned_get_current is used only for the non-as_of path of document_get.
use crate::engine::document::history::value::DecodedVersion;
use crate::nodedb::LockExt;
use crate::nodedb::NodeDbLite;
use crate::nodedb::convert::{loro_fields, loro_value_to_document};
use crate::storage::engine::StorageEngine;

impl<S: StorageEngine> NodeDbLite<S> {
    /// Read a single document by id.
    ///
    /// For bitemporal collections, delegates to `versioned_get_current` so the
    /// history table is the source of truth (mirrors Origin get.rs:10-28).
    /// For plain collections, reads directly from the CRDT store.
    pub(super) async fn document_get_impl(
        &self,
        collection: &str,
        id: &str,
    ) -> NodeDbResult<Option<Document>> {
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
            let crdt = crate::engine::crdt::crdt_view_for_collection(&self.crdt, collection)?;
            crdt.read_document(collection, id)
                .map(|value| loro_value_to_document(id, &value))
                .transpose()
                .map_err(NodeDbError::from)?
        };
        let Some(doc) = doc else {
            return Ok(None);
        };
        if !rls_admits_doc(&doc, &rls, &self.query_engine.crs_context()) {
            return Ok(None);
        }
        Ok(Some(doc))
    }

    /// Upsert native state, history, text, and secondary indexes in one durable batch.
    /// API valid time starts at the current wall-clock millisecond.
    pub(super) async fn document_put_impl(
        &self,
        collection: &str,
        doc: Document,
    ) -> NodeDbResult<()> {
        self.check_document_put_pressure(false, "document put")?;
        let guard = self.fts_state.admit_mutation().await?;
        let result = async {
            let (doc_id, fields) =
                crate::query::document_ops::unit::resolve_owned_document_identity(
                    &*self.storage,
                    collection,
                    doc,
                )
                .await?;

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

            Ok(())
        }
        .await;
        guard.finish(result)
    }

    /// Delete a document and its vector in every vector index of the collection.
    ///
    /// The row, its history version, its derived entries and the vector
    /// source rows commit in one batch, as a SQL DELETE does. A bitemporal
    /// collection ends each vector at the history ordinal, so a past cut
    /// still reads it.
    pub(super) async fn document_delete_impl(
        &self,
        collection: &str,
        id: &str,
    ) -> NodeDbResult<()> {
        let guard = self.fts_state.admit_mutation().await?;
        let result = async {
            let write_check = self
                .query_engine
                .rls_write_check(collection, crate::auth::RlsOp::Delete)?;
            let policy = crate::query::document_ops::policy::DocumentWritePolicy::compile(
                collection,
                &write_check,
            )?;
            if !matches!(write_check, nodedb_types::RlsWriteCheck::NoPolicyApplies)
                && let Some(existing) = self.read_existing_doc_fields(collection, id).await?
            {
                policy.admit(
                    &nodedb_types::Value::Object(existing),
                    &self.query_engine.crs_context(),
                )?;
            }
            // The vector lease comes first, as every vector source takes it.
            let mut vectors = PreparedVectorGroup::begin(&self.vector_state).await;
            let mut history =
                HistoryWrite::begin(&self.query_engine, guard.permit(), collection).await?;
            let sync = {
                let mut crdt = self.crdt.lock_or_recover();
                let sync = match crdt.read_document(collection, id) {
                    Some(stored) => self
                        .should_sync_doc(collection, &loro_value_to_document(id, &stored)?.fields),
                    None => true,
                };
                history.apply_with_sync(
                    &mut crdt,
                    collection,
                    &[(id, CrdtUnitWrite::Delete)],
                    sync,
                )?;
                sync
            };
            let ordinal = if history.keeps_history() {
                history.ordinal()
            } else {
                next_system_ordinal(guard.ordinal_admission())
            };
            let removed =
                stage_vector_removal(&self.query_engine, &mut vectors, collection, id, ordinal)
                    .await?;
            let Some(mut source) = history.prepare(&self.query_engine, collection).await? else {
                return vectors
                    .commit(Arc::clone(&self.fts_state.commits), guard.permit())
                    .await
                    .map_err(NodeDbError::from);
            };
            #[cfg(not(target_arch = "wasm32"))]
            if sync
                && !removed.held.is_empty()
                && let Some(queue) = &self.query_engine.vector_outbound
            {
                let batch = queue
                    .prepare_entries(outbound_deletes(collection, id, &removed.held))
                    .await?;
                source
                    .native_queues
                    .push(crate::storage::prepared_outbound::PreparedOutboundBatch::Vector(batch));
            }
            // Lite on wasm keeps no vector outbound queue.
            #[cfg(target_arch = "wasm32")]
            let _ = (sync, &removed);
            let (writes, sources, lease) = vectors.into_parts();
            source.writes.extend(writes);
            source.retained_guards.push(Box::new(lease));
            source.with_publication(sources).execute().await?;
            Ok(())
        }
        .await;
        guard.finish(result)
    }

    /// Read a document as-of a system time, optionally filtered by valid_time.
    ///
    /// Only valid on collections created `WITH (bitemporal=true)`. Returns an
    /// error when called on a plain document collection.
    ///
    /// When `as_of_ms` is `None`, delegates to `versioned_get_current` (same
    /// result as `document_get` for bitemporal collections). When `as_of_ms`
    /// is `Some(t)`, returns the version visible at system time `t`.
    pub(super) async fn document_get_as_of_impl(
        &self,
        collection: &str,
        id: &str,
        as_of_ms: Option<i64>,
        valid_time_ms: Option<i64>,
    ) -> NodeDbResult<Option<Document>> {
        if let Some(pin) = crate::storage::snapshot_scope::scoped_pin() {
            pin.check_collection(collection)?;
        }
        if !is_bitemporal(&*self.storage, collection).await? {
            return Err(NodeDbError::bad_request(
                "document_get_as_of requires a collection created WITH (bitemporal=true)",
            ));
        }
        let rls = self
            .query_engine
            .rls_read_filters(collection)
            .map_err(NodeDbError::from)?;

        // A millisecond cut reads at the last ordinal of that millisecond.
        // No cut reads at i64::MAX, the most-recent version, and still
        // applies the valid_time_ms filter that versioned_get_current skips.
        let sys_as_of = as_of_ms.map_or(i64::MAX, nodedb_types::ms_to_ordinal_upper);
        let version =
            versioned_get_as_of(&*self.storage, collection, id, sys_as_of, valid_time_ms).await?;

        let Some(doc) = version
            .map(|v| decoded_version_to_document(id, &v))
            .transpose()
            .map_err(NodeDbError::from)?
        else {
            return Ok(None);
        };
        if !rls_admits_doc(&doc, &rls, &self.query_engine.crs_context()) {
            return Ok(None);
        }
        Ok(Some(doc))
    }

    /// Put a document valid over `[valid_from_ms, valid_until_ms)`.
    ///
    /// The bounds follow the rule an INSERT naming `_ts_valid_from` and
    /// `_ts_valid_until` follows. Neither bound makes this `document_put`.
    /// `valid_until_ms` alone is refused, and so is an empty interval. A
    /// bound on a collection without `bitemporal=true` is refused.
    pub(super) async fn document_put_with_valid_time_impl(
        &self,
        collection: &str,
        doc: Document,
        valid_from_ms: Option<i64>,
        valid_until_ms: Option<i64>,
    ) -> NodeDbResult<()> {
        let interval =
            nodedb_sql::valid_time::row_interval(collection, valid_from_ms, valid_until_ms)
                .map_err(valid_time_refusal)?;
        let Some(interval) = interval else {
            return self.document_put_impl(collection, doc).await;
        };
        self.check_document_put_pressure(false, "document put")?;
        let (from_ms, until_ms) = ValidInterval::stored_bounds(Some(interval));
        let guard = self.fts_state.admit_mutation().await?;
        let result = async {
            if !is_bitemporal(&*self.storage, collection).await? {
                return Err(valid_time_refusal(ValidTimeWriteError::NotBitemporal {
                    collection: collection.to_string(),
                    column: TS_VALID_FROM.to_string(),
                }));
            }

            let (doc_id, fields) =
                crate::query::document_ops::unit::resolve_owned_document_identity(
                    &*self.storage,
                    collection,
                    doc,
                )
                .await?;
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
                // The outbound delta carries the interval, since a CRDT row
                // body never holds valid time.
                let mut crdt = self.crdt.lock_or_recover();
                history.apply_with_valid_time(
                    &mut crdt,
                    collection,
                    &[(&doc_id, CrdtUnitWrite::Upsert(&fields))],
                    self.should_sync_doc(collection, prepared.fields()),
                    interval,
                )?;
            }
            history
                .record_with_valid_time_and_inferred(
                    &self.query_engine,
                    collection,
                    from_ms,
                    until_ms,
                    inferred,
                )
                .await?;

            Ok(())
        }
        .await;
        guard.finish(result)
    }

    /// Read the current stored fields of `id` (with `id` populated), if present.
    async fn read_existing_doc_fields(
        &self,
        collection: &str,
        id: &str,
    ) -> Result<
        Option<std::collections::HashMap<String, nodedb_types::Value>>,
        crate::error::LiteError,
    > {
        let doc = if is_bitemporal(&*self.storage, collection).await? {
            versioned_get_current(&*self.storage, collection, id)
                .await?
                .map(|v| decoded_version_to_document(id, &v))
                .transpose()?
        } else {
            let crdt = crate::engine::crdt::crdt_view_for_collection(&self.crdt, collection)?;
            crdt.read_document(collection, id)
                .map(|value| loro_value_to_document(id, &value))
                .transpose()?
        };
        Ok(doc.map(|doc| {
            let mut fields = doc.fields;
            fields
                .entry("id".to_owned())
                .or_insert_with(|| nodedb_types::Value::String(doc.id));
            fields
        }))
    }

    /// Enforce `RlsOp::Update` on both existing and incoming images when
    /// overwriting an existing document, or `RlsOp::Insert` for new documents.
    async fn admit_document_put(
        &self,
        collection: &str,
        doc_id: &str,
        incoming: &std::collections::HashMap<String, nodedb_types::Value>,
    ) -> Result<(), crate::error::LiteError> {
        let mut incoming_row = incoming.clone();
        incoming_row
            .entry("id".to_owned())
            .or_insert_with(|| nodedb_types::Value::String(doc_id.to_owned()));
        let crs = self.query_engine.crs_context();
        let incoming_val = nodedb_types::Value::Object(incoming_row);

        let update_check = self
            .query_engine
            .rls_write_check(collection, crate::auth::RlsOp::Update)?;
        let insert_check = self
            .query_engine
            .rls_write_check(collection, crate::auth::RlsOp::Insert)?;
        let existing = if !matches!(update_check, nodedb_types::RlsWriteCheck::NoPolicyApplies)
            || !matches!(insert_check, nodedb_types::RlsWriteCheck::NoPolicyApplies)
        {
            self.read_existing_doc_fields(collection, doc_id).await?
        } else {
            None
        };
        match existing {
            Some(old_fields) => {
                let policy = crate::query::document_ops::policy::DocumentWritePolicy::compile(
                    collection,
                    &update_check,
                )?;
                policy.admit(&nodedb_types::Value::Object(old_fields), &crs)?;
                policy.admit(&incoming_val, &crs)?;
            }
            None => {
                let policy = crate::query::document_ops::policy::DocumentWritePolicy::compile(
                    collection,
                    &insert_check,
                )?;
                policy.admit(&incoming_val, &crs)?;
            }
        }
        Ok(())
    }
}

fn rls_admits_doc(
    doc: &Document,
    rls: &[nodedb_query::scan_filter::ScanFilter],
    crs: &nodedb_crs::CrsContext<'_>,
) -> bool {
    if rls.is_empty() {
        return true;
    }
    let mut fields = doc.fields.clone();
    fields
        .entry("id".to_owned())
        .or_insert_with(|| nodedb_types::Value::String(doc.id.clone()));
    nodedb_query::scan_filter::ScanFilter::rls_admits_value(
        rls,
        &nodedb_types::Value::Object(fields),
        crs,
    )
}

// ---------------------------------------------------------------------------
// Private helpers
// ---------------------------------------------------------------------------

/// The public error of a refused valid-time write, in the class Origin gives
/// it.
fn valid_time_refusal(fault: ValidTimeWriteError) -> NodeDbError {
    NodeDbError::from(crate::error::LiteError::from(nodedb_sql::SqlError::from(
        fault,
    )))
}

/// Decode the fields of a live document version without changing native types.
fn decoded_version_to_document(
    id: &str,
    version: &DecodedVersion,
) -> Result<Document, crate::error::LiteError> {
    let fields = crate::nodedb::convert::decode_document_fields(&version.body)?;
    let mut doc = Document::new(id);
    doc.fields = fields;
    Ok(doc)
}

#[cfg(test)]
#[path = "document_tests.rs"]
mod tests;
