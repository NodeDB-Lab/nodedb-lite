// SPDX-License-Identifier: Apache-2.0
//! DDL handler for CONVERT COLLECTION <name> TO document.
//!
//! One batch lands every document with its index entries, text and sparse
//! entries, and retires the strict source: its rows, history and schema,
//! its vector nodes and R-tree entries, its sparse entries and its meta.
//! The collection's indexes stay: they cover the documents. A failed
//! batch changes nothing, so the strict source stays whole.

use std::collections::HashSet;

use nodedb_types::columnar::StrictSchema;
use nodedb_types::result::QueryResult;
use nodedb_types::value::Value;

use crate::engine::crdt::engine::CrdtUnitWrite;
use crate::engine::fts::coordinator::TextMutationPermit;
#[cfg(feature = "fts")]
use crate::engine::fts::manager::TextStamp;
use crate::engine::strict::forget::ForgetStrictCollection;
use crate::error::LiteError;
use crate::index::IndexEngine;
use crate::nodedb::convert::value_to_loro;
use crate::query::document_ops::history_writes::HistoryWrite;
use crate::query::engine::LiteQueryEngine;
use crate::storage::engine::StorageEngine;

use super::super::engine_meta::collection_meta_deletes;
use super::retire::{Landing, SourceRemoval};
use super::schema::conversion_refused;

impl<S: StorageEngine> LiteQueryEngine<S> {
    /// Handle: CONVERT COLLECTION <name> TO document
    ///
    /// Reads from strict or columnar, writes as schemaless MessagePack documents.
    pub(in crate::query) async fn handle_convert_to_document(
        &self,
        sql: &str,
    ) -> Result<QueryResult, LiteError> {
        let parts: Vec<&str> = sql.split_whitespace().collect();
        let source_name = parts
            .get(2)
            .ok_or(LiteError::Query("expected collection name".into()))?
            .to_lowercase();
        crate::nodedb::collection::check_user_collection(&source_name)?;
        self.convert_to_document(&source_name).await
    }

    /// Convert the strict collection `source_name` to schemaless documents.
    /// The strict store's own schema drives tuple decoding, so the source
    /// format needs no plan-level hint.
    ///
    /// All or nothing: every tuple is decoded before any document is
    /// staged, and the documents and the retirement of the strict rows
    /// commit in one batch.
    pub(in crate::query) async fn convert_to_document(
        &self,
        source_name: &str,
    ) -> Result<QueryResult, LiteError> {
        let guard = self.fts_state.admit_mutation().await?;
        let result = self
            .convert_to_document_admitted(guard.permit(), source_name)
            .await;
        guard.finish(result)
    }

    pub(in crate::query) async fn convert_to_document_admitted(
        &self,
        permit: &TextMutationPermit,
        source_name: &str,
    ) -> Result<QueryResult, LiteError> {
        self.refuse_composite_source(source_name).await?;
        #[cfg(feature = "fts")]
        crate::engine::fts::checkpoint::persist_checkpoint_incomplete(&*self.storage).await?;
        let mut converted: u64 = 0;

        if let Some(schema) = self.strict.schema(source_name) {
            let rows = self.decode_strict_rows(source_name, &schema).await?;
            // The text of each strict row is indexed under its storage id.
            let strict_ids = rows
                .iter()
                .map(|values| self.strict.storage_id_for_row(source_name, values))
                .collect::<Result<Vec<_>, LiteError>>()?;
            // The collection's indexes cover documents from here on, so each
            // document staged below enters them, unique checks included.
            self.indexes
                .move_collection(
                    &*self.storage,
                    &self.fts_state.commits,
                    source_name,
                    IndexEngine::Document,
                )
                .await?;
            if let Err(e) = self
                .land_documents(permit, source_name, &schema, &rows, &strict_ids)
                .await
            {
                self.restore_indexes(source_name, IndexEngine::Strict)
                    .await?;
                return Err(e);
            }
            converted = rows.len() as u64;
        }

        self.register_collection(source_name);

        Ok(QueryResult {
            columns: vec!["result".into()],
            rows: vec![vec![Value::String(format!(
                "converted {converted} rows to document '{source_name}'"
            ))]],
            rows_affected: converted,
            command: None,
        })
    }

    /// Land `rows`, the rows of strict collection `name` under `schema`
    /// whose storage ids are `strict_ids`, as documents with fresh ids, in
    /// one batch under `permit` that retires the strict collection.
    ///
    /// The vector lease comes before the native candidate, as every vector
    /// source takes it. The sparse clear prepares before the documents'
    /// derived entries, so they write their sparse blobs from their own
    /// rows only. A refused document or a failed batch changes nothing.
    async fn land_documents(
        &self,
        permit: &TextMutationPermit,
        name: &str,
        schema: &StrictSchema,
        rows: &[Vec<Value>],
        strict_ids: &[String],
    ) -> Result<(), LiteError> {
        // Every document takes a fresh id, so no strict row's entry stays.
        let landing = Landing {
            ids: HashSet::new(),
            sparse_rows: &[],
            metadata: collection_meta_deletes(name),
        };
        let SourceRemoval {
            mut sparse,
            #[cfg(feature = "vector")]
            vectors,
            #[cfg(feature = "spatial")]
            mut spatial,
            ..
        } = self
            .stage_source_removal(permit, name, strict_ids, &landing)
            .await?;
        let mut history = HistoryWrite::begin(self, permit, name).await?;
        let mut written_ids = HashSet::with_capacity(rows.len());
        {
            let mut crdt = self.crdt.lock().map_err(|_| LiteError::LockPoisoned)?;
            for values in rows {
                let doc_id = nodedb_types::id_gen::uuid_v7();
                let fields = schema
                    .columns
                    .iter()
                    .zip(values.iter())
                    .map(|(col, val)| Ok((col.name.as_str(), value_to_loro(val)?)))
                    .collect::<Result<Vec<(&str, loro::LoroValue)>, LiteError>>()?;
                let write = [(doc_id.as_str(), CrdtUnitWrite::Upsert(&fields))];
                history
                    .apply(&mut crdt, name, &write)
                    .map_err(|e| conversion_refused(name, "document", &doc_id, e))?;
                written_ids.insert(doc_id);
            }
        }
        #[cfg(feature = "fts")]
        let mut commit = {
            let removal_stamp = TextStamp::transient(history.text_stamp_of(name).ordinal);
            let text_removals: Vec<(&str, TextStamp)> = strict_ids
                .iter()
                .filter(|id| !written_ids.contains(id.as_str()))
                .map(|id| (id.as_str(), removal_stamp))
                .collect();
            match history
                .prepare_with_text_removals(self, name, &text_removals)
                .await?
            {
                Some(commit) => commit,
                None => history.prepare_without_derived(self, name)?,
            }
        };
        #[cfg(not(feature = "fts"))]
        let mut commit = {
            let _ = written_ids;
            history.prepare_without_derived(self, name)?
        };
        commit.writes.extend(self.strict.drop_ops(name).await?);
        #[cfg(feature = "vector")]
        let (vector_writes, vector_sources, lease) = vectors.into_parts();
        #[cfg(feature = "vector")]
        commit.writes.extend(vector_writes);
        #[cfg(feature = "vector")]
        commit.retained_guards.push(Box::new(lease));
        #[cfg(not(feature = "vector"))]
        let vector_sources: Option<()> = None;
        #[cfg(feature = "spatial")]
        commit.writes.extend(spatial.take_writes()?);
        #[cfg(not(feature = "spatial"))]
        let spatial: Option<()> = None;
        commit.writes.extend(sparse.take_writes());
        commit.writes.extend(landing.metadata);
        // The sparse clear exposes before the documents' derived entries
        // do. The strict engine forgets the collection once the batch
        // commits.
        commit
            .with_publication((
                sparse,
                (
                    vector_sources,
                    (
                        spatial,
                        (
                            ForgetStrictCollection::new(&self.strict, name),
                            crate::storage::snapshot::StructuralEpochBump::new(
                                &self.fts_state.commits.snapshots,
                                name,
                            ),
                        ),
                    ),
                ),
            ))
            .execute()
            .await?;
        self.remove_schema_version(name);
        self.forget_field_rules(name)?;
        Ok(())
    }
}

#[cfg(all(test, not(target_arch = "wasm32")))]
mod tests {
    //! A strict collection converts to documents in one batch. A refused
    //! batch leaves the strict source whole and writes no document.

    use std::sync::atomic::Ordering;

    use nodedb_client::NodeDb;

    use super::super::test_support::{
        row_count, seed_strict, sorted, spatial_hits, sql, strict_ids, text_hits, vector_ids,
    };
    use crate::query::test_storage::open_fault_db;

    /// The fault mode that refuses the next batch deleting a strict row.
    const REFUSE_STRICT_DELETE: u8 = 10;

    #[tokio::test(flavor = "multi_thread")]
    async fn a_refused_batch_leaves_the_strict_source_whole() {
        let (db, mode) = open_fault_db().await;
        seed_strict(&db).await;
        let source = strict_ids(&db, "places");

        mode.store(REFUSE_STRICT_DELETE, Ordering::SeqCst);
        db.execute_sql("CONVERT COLLECTION places TO document", &[])
            .await
            .expect_err("the refused batch fails the conversion");

        assert!(db.strict.schema("places").is_some(), "strict lost it");
        assert!(
            db.crdt
                .lock()
                .expect("crdt lock")
                .list_ids("places")
                .is_empty(),
            "a document landed"
        );
        assert_eq!(row_count(&db, "places").await, 2);
        assert_eq!(spatial_hits(&db, "places", 10.0), vec![source[0].clone()]);
        assert_eq!(spatial_hits(&db, "places", 50.0), vec![source[1].clone()]);
        assert_eq!(vector_ids(&db, "places"), sorted(source.clone()));
        assert_eq!(text_hits(&db, "places").await, 1);

        // The source takes the conversion once storage accepts the batch.
        sql(&db, "CONVERT COLLECTION places TO document").await;
        assert!(db.strict.schema("places").is_none(), "strict kept it");
        assert_eq!(
            db.crdt.lock().expect("crdt lock").list_ids("places").len(),
            2
        );
        let entries = [spatial_hits(&db, "places", 10.0), vector_ids(&db, "places")].concat();
        assert!(
            source.iter().all(|id| !entries.contains(id)),
            "a strict row's entry stayed: {entries:?}"
        );
        assert_eq!(text_hits(&db, "places").await, 1);
    }
}
