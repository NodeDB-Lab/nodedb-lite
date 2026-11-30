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
        if is_bitemporal(&*self.storage, collection).await? {
            let version = versioned_get_current(&*self.storage, collection, id).await?;
            return version
                .map(|v| decoded_version_to_document(id, &v))
                .transpose()
                .map_err(NodeDbError::from);
        }

        let crdt = crate::engine::crdt::crdt_view_for_collection(&self.crdt, collection)?;
        let Some(value) = crdt.read_document(collection, id) else {
            return Ok(None);
        };
        Ok(Some(loro_value_to_document(id, &value)?))
    }

    /// Upsert native state, history, text, and secondary indexes in one durable batch.
    /// API valid time starts at the current wall-clock millisecond.
    pub(super) async fn document_put_impl(
        &self,
        collection: &str,
        doc: Document,
    ) -> NodeDbResult<()> {
        let guard = self.fts_state.admit_mutation().await?;
        let result = async {
            if self.governor.worst_engine_pressure() == nodedb_mem::PressureLevel::Emergency {
                return Err(NodeDbError::from(crate::error::LiteError::Backpressure {
                    detail: "document put rejected: memory governor is at Emergency pressure"
                        .into(),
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

        // A millisecond cut reads at the last ordinal of that millisecond.
        // No cut reads at i64::MAX, the most-recent version, and still
        // applies the valid_time_ms filter that versioned_get_current skips.
        let sys_as_of = as_of_ms.map_or(i64::MAX, nodedb_types::ms_to_ordinal_upper);
        let version =
            versioned_get_as_of(&*self.storage, collection, id, sys_as_of, valid_time_ms).await?;

        version
            .map(|v| decoded_version_to_document(id, &v))
            .transpose()
            .map_err(NodeDbError::from)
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
