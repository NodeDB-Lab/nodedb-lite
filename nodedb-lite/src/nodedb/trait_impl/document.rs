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
        if is_bitemporal(&*self.storage, collection)
            .await
            .map_err(NodeDbError::storage)?
        {
            let version = versioned_get_current(&*self.storage, collection, id)
                .await
                .map_err(NodeDbError::storage)?;
            return version
                .map(|v| decoded_version_to_document(id, &v))
                .transpose()
                .map_err(NodeDbError::storage);
        }

        let crdt = self.crdt.lock_or_recover();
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
        let guard = self
            .fts_state
            .admit_mutation()
            .await
            .map_err(NodeDbError::storage)?;
        let result = async {
            if self.governor.worst_engine_pressure() == nodedb_mem::PressureLevel::Emergency {
                return Err(NodeDbError::storage(
                    crate::error::LiteError::Backpressure {
                        detail: "document put rejected: memory governor is at Emergency pressure"
                            .into(),
                    },
                ));
            }

            let doc_id = if doc.id.is_empty() {
                nodedb_types::id_gen::uuid_v7()
            } else {
                doc.id.clone()
            };

            let mut history = HistoryWrite::begin(&self.query_engine, guard.permit(), collection)
                .await
                .map_err(NodeDbError::storage)?;
            let fields = loro_fields(&doc.fields)?;
            {
                let mut crdt = self.crdt.lock_or_recover();
                history
                    .apply_with_sync(
                        &mut crdt,
                        collection,
                        &[(&doc_id, CrdtUnitWrite::Upsert(&fields))],
                        self.should_sync_doc(collection, &doc.fields),
                    )
                    .map_err(NodeDbError::storage)?;
            }
            // The put replaces the whole document, so the row is valid for all time.
            history
                .record(&self.query_engine, collection, [doc_id.as_str()])
                .await
                .map_err(NodeDbError::storage)?;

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
        let guard = self
            .fts_state
            .admit_mutation()
            .await
            .map_err(NodeDbError::storage)?;
        let result = async {
            // The vector lease comes first, as every vector source takes it.
            let mut vectors = PreparedVectorGroup::begin(&self.vector_state).await;
            let mut history = HistoryWrite::begin(&self.query_engine, guard.permit(), collection)
                .await
                .map_err(NodeDbError::storage)?;
            let sync = {
                let mut crdt = self.crdt.lock_or_recover();
                let sync = match crdt.read_document(collection, id) {
                    Some(stored) => self
                        .should_sync_doc(collection, &loro_value_to_document(id, &stored)?.fields),
                    None => true,
                };
                history
                    .apply_with_sync(&mut crdt, collection, &[(id, CrdtUnitWrite::Delete)], sync)
                    .map_err(NodeDbError::storage)?;
                sync
            };
            let ordinal = if history.keeps_history() {
                history.ordinal()
            } else {
                next_system_ordinal()
            };
            let removed =
                stage_vector_removal(&self.query_engine, &mut vectors, collection, id, ordinal)
                    .await
                    .map_err(NodeDbError::storage)?;
            let Some(mut source) = history
                .prepare(&self.query_engine, collection)
                .await
                .map_err(NodeDbError::storage)?
            else {
                return vectors
                    .commit(Arc::clone(&self.fts_state.commits))
                    .await
                    .map_err(NodeDbError::storage);
            };
            #[cfg(not(target_arch = "wasm32"))]
            if sync
                && !removed.held.is_empty()
                && let Some(queue) = &self.query_engine.vector_outbound
            {
                let batch = queue
                    .prepare_entries(outbound_deletes(collection, id, &removed.held))
                    .await
                    .map_err(NodeDbError::storage)?;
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
            source
                .with_publication(sources)
                .execute()
                .await
                .map_err(NodeDbError::storage)?;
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
        if !is_bitemporal(&*self.storage, collection)
            .await
            .map_err(NodeDbError::storage)?
        {
            return Err(NodeDbError::storage(
                "document_get_as_of requires a collection created WITH (bitemporal=true)",
            ));
        }

        // A millisecond cut reads at the last ordinal of that millisecond.
        // No cut reads at i64::MAX, the most-recent version, and still
        // applies the valid_time_ms filter that versioned_get_current skips.
        let sys_as_of = as_of_ms.map_or(i64::MAX, nodedb_types::ms_to_ordinal_upper);
        let version = versioned_get_as_of(&*self.storage, collection, id, sys_as_of, valid_time_ms)
            .await
            .map_err(NodeDbError::storage)?;

        version
            .map(|v| decoded_version_to_document(id, &v))
            .transpose()
            .map_err(NodeDbError::storage)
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
        let guard = self
            .fts_state
            .admit_mutation()
            .await
            .map_err(NodeDbError::storage)?;
        let result = async {
            if !is_bitemporal(&*self.storage, collection)
                .await
                .map_err(NodeDbError::storage)?
            {
                return Err(valid_time_refusal(ValidTimeWriteError::NotBitemporal {
                    collection: collection.to_string(),
                    column: TS_VALID_FROM.to_string(),
                }));
            }

            let doc_id = if doc.id.is_empty() {
                nodedb_types::id_gen::uuid_v7()
            } else {
                doc.id.clone()
            };
            let mut history = HistoryWrite::begin(&self.query_engine, guard.permit(), collection)
                .await
                .map_err(NodeDbError::storage)?;
            let fields = loro_fields(&doc.fields)?;
            {
                // The outbound delta carries the interval, since a CRDT row
                // body never holds valid time.
                let mut crdt = self.crdt.lock_or_recover();
                history
                    .apply_with_valid_time(
                        &mut crdt,
                        collection,
                        &[(&doc_id, CrdtUnitWrite::Upsert(&fields))],
                        self.should_sync_doc(collection, &doc.fields),
                        interval,
                    )
                    .map_err(NodeDbError::storage)?;
            }
            history
                .record_with_valid_time(&self.query_engine, collection, from_ms, until_ms)
                .await
                .map_err(NodeDbError::storage)?;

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
mod tests {
    use crate::{LiteConfig, NodeDbLite, PagedbStorageMem};
    use nodedb_client::NodeDb;
    use nodedb_types::document::Document;
    use nodedb_types::value::Value;

    #[tokio::test]
    async fn document_write_waits_for_admission_and_nested_sql_writes_finish() {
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
        let mut doc = Document::new("a");
        doc.set("body", Value::String("coordinated source".into()));
        let permit = db.fts_state.admit_exclusive().await.unwrap();
        let mut write = Box::pin(db.document_put("docs", doc));
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(10), &mut write)
                .await
                .is_err()
        );
        assert!(db.document_get("docs", "a").await.unwrap().is_none());
        drop(permit);
        write.await.unwrap();
        assert!(db.document_get("docs", "a").await.unwrap().is_some());
        db.execute_sql("CREATE COLLECTION copied", &[])
            .await
            .unwrap();
        let result = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            db.execute_sql("INSERT INTO copied SELECT * FROM docs", &[]),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(result.rows_affected, 1);
    }

    /// `[from, until)` with `from >= until` holds no instant. The put is
    /// refused as a data exception and writes no version.
    #[tokio::test]
    async fn an_empty_valid_interval_is_refused() {
        let storage = PagedbStorageMem::open_in_memory().await.unwrap();
        let db = NodeDbLite::open(storage).await.unwrap();
        db.execute_sql("CREATE COLLECTION docs WITH (bitemporal=true)", &[])
            .await
            .unwrap();
        for (from_ms, until_ms) in [(200, 200), (200, 100)] {
            let mut doc = Document::new("a");
            doc.set("body", Value::String("empty".into()));
            let err = db
                .document_put_with_valid_time("docs", doc, Some(from_ms), Some(until_ms))
                .await
                .expect_err("an empty interval is refused");
            assert_eq!(
                err.code(),
                nodedb_types::error::ErrorCode::DATA_EXCEPTION,
                "{err}"
            );
        }
        assert!(db.document_get("docs", "a").await.unwrap().is_none());
    }

    /// A put that names an interval queues its own delta carrying it, since
    /// a CRDT row body holds no valid time. Two puts with different
    /// intervals never share a delta, and a plain put names none.
    #[tokio::test]
    async fn a_named_interval_rides_its_own_pending_delta() {
        let storage = PagedbStorageMem::open_in_memory().await.unwrap();
        let db = NodeDbLite::open(storage).await.unwrap();
        db.execute_sql("CREATE COLLECTION docs WITH (bitemporal=true)", &[])
            .await
            .unwrap();
        for (id, from_ms, until_ms) in [("a", Some(100), Some(200)), ("b", Some(300), None)] {
            let mut doc = Document::new(id);
            doc.set("body", Value::String(id.into()));
            db.document_put_with_valid_time("docs", doc, from_ms, until_ms)
                .await
                .unwrap();
        }
        let mut plain = Document::new("c");
        plain.set("body", Value::String("c".into()));
        db.document_put("docs", plain).await.unwrap();

        let named: Vec<(String, Option<i64>, Option<i64>)> = db
            .pending_crdt_deltas()
            .unwrap()
            .into_iter()
            .filter(|delta| delta.collection == "docs")
            .map(|delta| (delta.document_id, delta.valid_from_ms, delta.valid_until_ms))
            .collect();
        assert_eq!(
            named,
            vec![
                ("a".to_string(), Some(100), Some(200)),
                ("b".to_string(), Some(300), None),
                ("c".to_string(), None, None),
            ]
        );
    }

    async fn bitemporal_db() -> std::sync::Arc<NodeDbLite<PagedbStorageMem>> {
        let storage = PagedbStorageMem::open_in_memory().await.unwrap();
        let db = NodeDbLite::open(storage).await.unwrap();
        db.execute_sql("CREATE COLLECTION docs WITH (bitemporal=true)", &[])
            .await
            .unwrap();
        db
    }

    fn body(id: &str, text: &str) -> Document {
        let mut doc = Document::new(id);
        doc.set("body", Value::String(text.into()));
        doc
    }

    /// Whether `id` is visible at valid time `vt` in the current version.
    async fn visible_at(db: &NodeDbLite<PagedbStorageMem>, id: &str, vt: i64) -> bool {
        db.document_get_as_of("docs", id, None, Some(vt))
            .await
            .unwrap()
            .is_some()
    }

    /// A put with no bounds is valid for all time, `[i64::MIN, i64::MAX)`,
    /// so it is visible at a valid time before the put ran.
    #[tokio::test]
    async fn a_plain_put_is_valid_for_all_time() {
        let db = bitemporal_db().await;
        db.document_put("docs", body("a", "plain")).await.unwrap();
        for vt in [i64::MIN, -1, 0, 1_000, i64::MAX - 1] {
            assert!(visible_at(&db, "a", vt).await, "valid time {vt}");
        }
    }

    /// A plain put replaces the whole document, so it replaces a bounded
    /// interval with all time.
    #[tokio::test]
    async fn a_plain_put_over_a_bounded_row_restores_all_time() {
        let db = bitemporal_db().await;
        db.document_put_with_valid_time("docs", body("a", "bounded"), Some(100), Some(200))
            .await
            .unwrap();
        assert!(!visible_at(&db, "a", 50).await);
        db.document_put("docs", body("a", "plain")).await.unwrap();
        assert!(visible_at(&db, "a", 50).await);
        assert!(visible_at(&db, "a", 250).await);
    }

    /// A vector merge keeps the row's fields, so it keeps the row's stored
    /// interval too.
    #[tokio::test]
    async fn a_vector_merge_keeps_the_stored_interval() {
        let db = bitemporal_db().await;
        db.document_put_with_valid_time("docs", body("a", "bounded"), Some(100), Some(200))
            .await
            .unwrap();
        db.vector_insert("docs", "a", &[1.0, 0.0], None)
            .await
            .unwrap();
        assert!(visible_at(&db, "a", 150).await);
        assert!(!visible_at(&db, "a", 50).await);
        assert!(!visible_at(&db, "a", 250).await);
        let row = db
            .document_get_as_of("docs", "a", None, Some(150))
            .await
            .unwrap()
            .expect("the merged row is current at 150");
        assert_eq!(row.get("body"), Some(&Value::String("bounded".into())));
    }

    /// A vector merge onto a row with no version starts it at all time.
    #[tokio::test]
    async fn a_vector_merge_onto_a_new_row_is_valid_for_all_time() {
        let db = bitemporal_db().await;
        db.vector_insert("docs", "a", &[1.0, 0.0], None)
            .await
            .unwrap();
        assert!(visible_at(&db, "a", 0).await);
        assert!(visible_at(&db, "a", i64::MIN).await);
    }

    /// `document_put_with_vector` replaces the document, so the row takes
    /// all time even over a bounded interval.
    #[tokio::test]
    async fn a_put_with_vector_restores_all_time() {
        let db = bitemporal_db().await;
        db.document_put_with_valid_time("docs", body("a", "bounded"), Some(100), Some(200))
            .await
            .unwrap();
        db.document_put_with_vector("docs", body("a", "replaced"), "docs", "a", &[1.0, 0.0])
            .await
            .unwrap();
        assert!(visible_at(&db, "a", 50).await);
        assert!(visible_at(&db, "a", 250).await);
    }

    /// A delete ends the row at every valid time.
    #[tokio::test]
    async fn a_delete_hides_the_row_at_every_valid_time() {
        let db = bitemporal_db().await;
        db.document_put("docs", body("a", "plain")).await.unwrap();
        db.document_delete("docs", "a").await.unwrap();
        for vt in [i64::MIN, 0, i64::MAX - 1] {
            assert!(!visible_at(&db, "a", vt).await, "valid time {vt}");
        }
    }
}
