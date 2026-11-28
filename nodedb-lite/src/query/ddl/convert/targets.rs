// SPDX-License-Identifier: Apache-2.0
//! DDL handlers for CONVERT COLLECTION between storage modes.
//!
//! - CONVERT COLLECTION <name> TO strict (<col_defs>)
//! - CONVERT COLLECTION <name> TO document
//!
//! The columnar target lives in the sibling `columnar` module.
//!
//! Each conversion gives the rows new ids. Their sparse entries move with
//! them: one batch replaces every sparse entry of the collection with the
//! entries the converted rows derive. The same batch removes the source
//! rows with their vector nodes, their R-tree entries and the source's
//! collection meta.

use std::collections::HashSet;

use nodedb_types::columnar::StrictSchema;
use nodedb_types::result::QueryResult;
use nodedb_types::value::Value;

use crate::engine::crdt::engine::CrdtUnitWrite;
use crate::engine::fts::manager::TextStamp;
use crate::engine::sparse_vector::clear::PreparedSparseReplacement;
use crate::engine::strict::forget::ForgetStrictCollection;
use crate::engine::strict::prepared::public_row;
use crate::engine::vector::prepared_source::PreparedVectorGroup;
use crate::error::LiteError;
use crate::index::IndexEngine;
use crate::query::document_ops::history_writes::HistoryWrite;
use crate::query::engine::LiteQueryEngine;
use crate::storage::engine::StorageEngine;
use crate::storage::source_commit::OwnedPreparedSource;

use super::super::engine_meta::collection_meta_deletes;
use super::retire::Landing;
use super::schema::{conversion_refused, document_to_row, parse_convert_sql};
use crate::nodedb::convert::value_to_loro;

impl<S: StorageEngine> LiteQueryEngine<S> {
    /// Handle: CONVERT COLLECTION <name> TO strict (<col_defs>)
    ///
    /// Reads all schemaless documents from the CRDT engine, validates each
    /// against the target schema, and writes as Binary Tuples in the strict engine.
    /// The original schemaless collection is dropped after successful conversion.
    pub(in crate::query) async fn handle_convert_to_strict(
        &self,
        sql: &str,
    ) -> Result<QueryResult, LiteError> {
        let (source_name, target_schema) = parse_convert_sql(sql, "strict")?;
        crate::nodedb::collection::check_user_collection(&source_name)?;
        self.convert_to_strict(&source_name, target_schema).await
    }

    /// Convert the schemaless collection `source_name` to strict under
    /// `target_schema`. Rows come from the CRDT store, the only schemaless
    /// store Lite keeps, so the source format needs no plan-level hint.
    ///
    /// All or nothing: a document the strict engine refuses rolls the new
    /// strict collection back and leaves the schemaless collection as it was.
    pub(in crate::query) async fn convert_to_strict(
        &self,
        source_name: &str,
        target_schema: StrictSchema,
    ) -> Result<QueryResult, LiteError> {
        let guard = self.fts_state.admit_mutation().await?;
        let result = self
            .convert_to_strict_admitted(guard.permit(), source_name, target_schema)
            .await;
        guard.finish(result)
    }

    pub(in crate::query) async fn convert_to_strict_admitted(
        &self,
        permit: &crate::engine::fts::coordinator::TextMutationPermit,
        source_name: &str,
        target_schema: StrictSchema,
    ) -> Result<QueryResult, LiteError> {
        crate::engine::fts::checkpoint::persist_checkpoint_incomplete(&*self.storage).await?;
        // Read all documents from the source (CRDT/schemaless).
        let docs: Vec<nodedb_types::document::Document> = {
            let crdt = self.crdt.lock().map_err(|_| LiteError::LockPoisoned)?;
            crdt.list_ids(source_name)
                .iter()
                .filter_map(|id| {
                    crdt.read(source_name, id).map(|loro_val| {
                        crate::nodedb::convert::loro_value_to_document(id, &loro_val)
                    })
                })
                .collect::<Result<_, LiteError>>()?
        };

        if docs.is_empty() {
            return Err(LiteError::Query(format!(
                "collection '{source_name}' is empty or does not exist"
            )));
        }

        // Create the strict collection.
        self.strict
            .create_collection(source_name, target_schema.clone())
            .await?;

        // The collection's indexes cover the strict rows from here on, so
        // each row inserted below enters them, unique checks included.
        self.indexes
            .move_collection(
                &*self.storage,
                &self.fts_state.commits,
                source_name,
                IndexEngine::Strict,
            )
            .await?;

        // Convert each document to a row and insert.
        let mut inserted: Vec<Vec<Value>> = Vec::with_capacity(docs.len());
        for doc in &docs {
            let values = document_to_row(&doc.fields, &target_schema.columns);
            if let Err(e) = self
                .strict
                .insert(permit.ordinal_admission(), source_name, &values)
                .await
            {
                self.strict.drop_collection(source_name).await?;
                self.restore_indexes(source_name, IndexEngine::Document)
                    .await?;
                return Err(conversion_refused(source_name, "strict", &doc.id, e));
            }
            inserted.push(values);
        }

        // Drop the schemaless documents, with their vector nodes and R-tree
        // entries, in one durable commit: every document becomes a row, or
        // every document stays. The same commit moves the sparse entries to
        // the row ids and removes the documents' meta.
        let ids = inserted
            .iter()
            .map(|values| self.strict.storage_id_for_row(source_name, values))
            .collect::<Result<Vec<_>, LiteError>>()?;
        let sparse_rows: Vec<(&str, Option<Value>)> = ids
            .iter()
            .zip(&inserted)
            .map(|(id, values)| (id.as_str(), Some(public_row(&target_schema, values))))
            .collect();
        let doc_ids: Vec<String> = docs.iter().map(|doc| doc.id.clone()).collect();
        let landing = Landing {
            ids: ids.iter().map(String::as_str).collect(),
            sparse_rows: &sparse_rows,
            metadata: collection_meta_deletes(source_name),
        };
        let ordinal = match self
            .retire_schemaless_source(permit, source_name, &doc_ids, landing)
            .await
        {
            Ok(ordinal) => ordinal,
            Err(e) => {
                self.strict.drop_collection(source_name).await?;
                self.restore_indexes(source_name, IndexEngine::Document)
                    .await?;
                return Err(e);
            }
        };

        // The documents are rows now: their text is indexed under row ids.
        self.fts_state
            .manager
            .lock()
            .map_err(|_| LiteError::LockPoisoned)?
            .remove_collection_postings(source_name)?;
        // The rows store no version, so their text keeps no history. It
        // stamps the ordinal the commit published.
        let stamp = TextStamp::transient(ordinal);
        crate::query::text_index::index_strict_rows(
            self,
            source_name,
            inserted.iter().map(Vec::as_slice),
            stamp,
        )?;

        self.register_strict_collection(source_name);

        let converted = inserted.len() as u64;
        Ok(QueryResult {
            columns: vec!["result".into()],
            rows: vec![vec![Value::String(format!(
                "converted {converted} documents to strict '{source_name}'"
            ))]],
            rows_affected: converted,
            command: None,
        })
    }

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
    /// written, and a document write that fails removes the documents
    /// already written and leaves the strict collection in place.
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
        permit: &crate::engine::fts::coordinator::TextMutationPermit,
        source_name: &str,
    ) -> Result<QueryResult, LiteError> {
        crate::engine::fts::checkpoint::persist_checkpoint_incomplete(&*self.storage).await?;
        let mut written: Vec<String> = Vec::new();

        if let Some(schema) = self.strict.schema(source_name) {
            let rows = self.decode_strict_rows(source_name, &schema).await?;
            // The text of each strict row is indexed under its storage id.
            let strict_ids = rows
                .iter()
                .map(|values| self.strict.storage_id_for_row(source_name, values))
                .collect::<Result<Vec<_>, LiteError>>()?;
            // The collection's indexes cover documents from here on, so each
            // document written below enters them, unique checks included.
            self.indexes
                .move_collection(
                    &*self.storage,
                    &self.fts_state.commits,
                    source_name,
                    IndexEngine::Document,
                )
                .await?;
            // Every document stages in one candidate and commits with its
            // index entries and text, unique checks included. The live
            // documents change only after that commit.
            let mut history = HistoryWrite::begin(self, permit, source_name).await?;
            let staged = {
                let mut crdt = self.crdt.lock().map_err(|_| LiteError::LockPoisoned)?;
                let mut result = Ok(());
                for values in &rows {
                    let doc_id = nodedb_types::id_gen::uuid_v7();
                    let fields = schema
                        .columns
                        .iter()
                        .zip(values.iter())
                        .map(|(col, val)| Ok((col.name.as_str(), value_to_loro(val)?)))
                        .collect::<Result<Vec<(&str, loro::LoroValue)>, LiteError>>();
                    let fields = match fields {
                        Ok(fields) => fields,
                        Err(e) => {
                            result = Err(e);
                            break;
                        }
                    };
                    let write = [(doc_id.as_str(), CrdtUnitWrite::Upsert(&fields))];
                    if let Err(e) = history.apply(&mut crdt, source_name, &write) {
                        result = Err(conversion_refused(source_name, "document", &doc_id, e));
                        break;
                    }
                    written.push(doc_id);
                }
                result
            };
            let recorded = match staged {
                Ok(()) => {
                    history
                        .record(self, source_name, written.iter().map(String::as_str))
                        .await
                }
                Err(e) => Err(e),
            };
            let stamp = history.text_stamp_of(source_name);
            // The write's guards go before the index move takes its own.
            drop(history);
            if let Err(e) = recorded {
                self.restore_indexes(source_name, IndexEngine::Strict)
                    .await?;
                return Err(e);
            }

            // Drop the strict collection. The same batch moves the sparse
            // entries to the document ids.
            let sparse_rows: Vec<(&str, Option<Value>)> = written
                .iter()
                .zip(&rows)
                .map(|(id, values)| (id.as_str(), Some(public_row(&schema, values))))
                .collect();
            self.drop_strict_replacing_sparse(permit, source_name, &strict_ids, &sparse_rows)
                .await?;

            // The rows are documents: the commit indexed their text
            // under the new document ids, so the text under each strict
            // row's id ends at the write's stamp. The documents store no
            // version, so their text keeps no history.
            let mut manager = self
                .fts_state
                .manager
                .lock()
                .map_err(|_| LiteError::LockPoisoned)?;
            for id in &strict_ids {
                manager.remove_document_fields_at(source_name, id, stamp)?;
            }
        }

        self.register_collection(source_name);

        let converted = written.len() as u64;
        Ok(QueryResult {
            columns: vec!["result".into()],
            rows: vec![vec![Value::String(format!(
                "converted {converted} rows to document '{source_name}'"
            ))]],
            rows_affected: converted,
            command: None,
        })
    }

    /// Drop the strict collection `name`, whose rows carry `strict_ids`,
    /// with their vector nodes and R-tree entries and the collection's meta,
    /// and replace its sparse entries with the entries `sparse_rows` derive,
    /// in one durable batch, under `permit`. The collection's indexes stay:
    /// they cover the documents. The strict engine forgets the collection
    /// once the batch commits.
    ///
    /// The batch queues what a strict drop queues: nothing.
    async fn drop_strict_replacing_sparse(
        &self,
        permit: &crate::engine::fts::coordinator::TextMutationPermit,
        name: &str,
        strict_ids: &[String],
        sparse_rows: &[(&str, Option<Value>)],
    ) -> Result<(), LiteError> {
        let landed: HashSet<&str> = sparse_rows.iter().map(|(id, _)| *id).collect();
        let mut sparse = PreparedSparseReplacement::prepare(
            &self.sparse_state,
            self.storage.as_ref(),
            name,
            sparse_rows,
        )
        .await?;
        let mut vectors = PreparedVectorGroup::begin(&self.vector_state).await;
        let ordinal = crate::runtime::next_system_ordinal(permit.ordinal_admission());
        let mut spatial = self
            .stage_source_spatial_removal(name, &landed, ordinal)
            .await?;
        self.stage_source_vector_removal(&mut vectors, name, strict_ids, &landed, ordinal)
            .await?;
        let mut writes = self.strict.drop_ops(name).await?;
        let (vector_writes, vector_sources, lease) = vectors.into_parts();
        writes.extend(vector_writes);
        writes.extend(spatial.take_writes()?);
        writes.extend(sparse.take_writes());
        writes.extend(collection_meta_deletes(name));
        let guards: Vec<Box<dyn Send>> = vec![Box::new(lease)];
        OwnedPreparedSource {
            storage: std::sync::Arc::clone(&self.storage),
            registry: std::sync::Arc::clone(&self.fts_state.commits),
            writes,
            publication: (
                vector_sources,
                (
                    spatial,
                    (sparse, ForgetStrictCollection::new(&self.strict, name)),
                ),
            ),
            #[cfg(not(target_arch = "wasm32"))]
            queues: Vec::new(),
            guards,
        }
        .execute_admitted(permit)
        .await
    }
}
