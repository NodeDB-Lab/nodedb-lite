// SPDX-License-Identifier: Apache-2.0
//! DDL handler for CONVERT COLLECTION <name> TO strict (<col_defs>).
//!
//! The document and columnar targets live in the sibling `document_target`
//! and `columnar` modules.
//!
//! The converted rows land through the strict write path, in one batch
//! that also retires the documents. Each row commits with its index
//! entries, its text, its sparse entries, the vector nodes of its VECTOR
//! columns and the R-tree entries of its GEOMETRY columns. The same batch
//! deletes the documents with the vector nodes and R-tree entries of every
//! id no row carries, clears the sparse entries the rows do not derive,
//! and removes the documents' meta.

use std::collections::BTreeMap;
use std::sync::Arc;

use nodedb_types::columnar::StrictSchema;
use nodedb_types::document::Document;
use nodedb_types::result::QueryResult;
use nodedb_types::value::Value;

use crate::engine::fts::coordinator::TextMutationPermit;
#[cfg(feature = "fts")]
use crate::engine::fts::manager::TextStamp;
use crate::engine::strict::prepared::{PreparedStrictUnit, StrictPutMode};
use crate::error::LiteError;
use crate::index::IndexEngine;
use crate::query::document_ops::history_writes::HistoryWrite;
use crate::query::document_ops::unit::{
    BlockStrict, prepare_block_strict_with_removals, statement_rows,
};
#[cfg(feature = "columnar")]
use crate::query::document_ops::unit::{DerivedEntries, derives, strict_derived};
use crate::query::engine::LiteQueryEngine;
use crate::storage::engine::StorageEngine;
use crate::storage::source_commit::AnyPublication;

use super::super::composite_key::{declared_key_columns, refuse_unsupported_composite_key};
use super::super::engine_meta::{collection_meta_deletes, read_collection_meta};
use super::retire::{Landing, SourceRemoval};
use super::schema::{
    conversion_refused, default_convert_schema, document_to_row_with_id, parse_convert_strict_sql,
    schema_from_type_guards,
};

impl<S: StorageEngine> LiteQueryEngine<S> {
    /// Handle: CONVERT [COLLECTION] <name> TO strict|document_strict [(<col_defs>)]
    ///
    /// Reads all schemaless documents from the CRDT engine, validates each
    /// against the target schema, and writes as Binary Tuples in the strict engine.
    /// The original schemaless collection is dropped after successful conversion.
    pub(in crate::query) async fn handle_convert_to_strict(
        &self,
        sql: &str,
    ) -> Result<QueryResult, LiteError> {
        let (source_name, explicit_schema) = parse_convert_strict_sql(sql)?;
        crate::nodedb::collection::check_user_collection(&source_name)?;
        let target_schema = match explicit_schema {
            Some(schema) => schema,
            None => match read_collection_meta(&*self.storage, &source_name).await? {
                Some(meta) if !meta.type_guards.is_empty() => {
                    schema_from_type_guards(&meta.type_guards)?
                }
                _ => default_convert_schema(),
            },
        };
        self.convert_to_strict(&source_name, target_schema).await
    }

    /// Convert the schemaless collection `source_name` to strict under
    /// `target_schema`. Rows come from the CRDT store, the only schemaless
    /// store Lite keeps, so the source format needs no plan-level hint.
    ///
    /// All or nothing: a document the strict engine refuses, or a failed
    /// batch, rolls the new strict collection back and leaves the
    /// schemaless collection as it was.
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
        permit: &TextMutationPermit,
        source_name: &str,
        target_schema: StrictSchema,
    ) -> Result<QueryResult, LiteError> {
        self.refuse_composite_source(source_name).await?;
        // A strict collection keys a row by one column.
        refuse_unsupported_composite_key(false, &declared_key_columns(&target_schema.columns))?;
        #[cfg(feature = "fts")]
        crate::engine::fts::checkpoint::persist_checkpoint_incomplete(&*self.storage).await?;
        // Read all documents from the source (CRDT/schemaless).
        let docs: Vec<Document> = {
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
        // each converted row enters them, unique checks included.
        if let Err(e) = self
            .indexes
            .move_collection(
                &*self.storage,
                &self.fts_state.commits,
                source_name,
                IndexEngine::Strict,
            )
            .await
        {
            self.strict.drop_collection(source_name).await?;
            return Err(e);
        }

        let rows: Vec<Vec<Value>> = docs
            .iter()
            .map(|doc| document_to_row_with_id(Some(&doc.id), &doc.fields, &target_schema.columns))
            .collect();
        if let Err(e) = self
            .land_strict_rows(permit, source_name, &docs, &rows)
            .await
        {
            self.strict.drop_collection(source_name).await?;
            self.restore_indexes(source_name, IndexEngine::Document)
                .await?;
            return Err(e);
        }

        self.register_strict_collection(source_name);

        let converted = rows.len() as u64;
        Ok(QueryResult {
            columns: vec!["result".into()],
            rows: vec![vec![Value::String(format!(
                "converted {converted} documents to strict '{source_name}'"
            ))]],
            rows_affected: converted,
            command: None,
        })
    }

    /// Land `rows`, the strict rows of `docs` in strict collection `name`,
    /// in one batch under `permit` that also retires the documents.
    ///
    /// The batch takes the locks a strict write takes, in its order: the
    /// vector lease, the bitemporal build guard, `durable_ddl` for reading
    /// and the index row lock. The name has a strict schema, so the native
    /// candidate keeps no history and takes no second build guard.
    ///
    /// A refused row or a failed batch changes nothing.
    async fn land_strict_rows(
        &self,
        permit: &TextMutationPermit,
        name: &str,
        docs: &[Document],
        rows: &[Vec<Value>],
    ) -> Result<(), LiteError> {
        let schema = self
            .strict
            .schema(name)
            .ok_or_else(|| LiteError::collection_not_found("strict", name))?;
        let ids = rows
            .iter()
            .map(|values| self.strict.storage_id_for_row(name, values))
            .collect::<Result<Vec<_>, LiteError>>()?;
        let doc_ids: Vec<String> = docs.iter().map(|doc| doc.id.clone()).collect();
        // The rows derive their own sparse entries in the batch. The
        // removal clears every other sparse entry of the collection.
        let landing = Landing {
            ids: ids.iter().map(String::as_str).collect(),
            sparse_rows: &[],
            metadata: collection_meta_deletes(name),
        };
        let SourceRemoval {
            mut sparse,
            #[cfg(feature = "vector")]
            mut vectors,
            #[cfg(feature = "spatial")]
            mut spatial,
            ordinal,
            ..
        } = self
            .stage_source_removal(permit, name, &doc_ids, &landing)
            .await?;
        let build = Arc::clone(&self.indexes.bitemporal_build)
            .read_owned()
            .await;
        let mut history = HistoryWrite::begin(self, permit, name).await?;
        let row_lock = Arc::clone(&self.indexes.durable_rows).lock_owned().await;
        {
            let mut crdt = self.crdt.lock().map_err(|_| LiteError::LockPoisoned)?;
            history.stage_clear(&mut crdt, name)?;
        }

        let mut source =
            PreparedStrictUnit::begin(Arc::clone(&self.strict), permit.ordinal_admission(), name)?;
        #[cfg(feature = "columnar")]
        let crs = self.crs_context();
        #[cfg(feature = "columnar")]
        let geometry = derives(&schema.columns, DerivedEntries::Spatial);
        #[cfg(feature = "spatial")]
        let mut steps = Vec::new();
        for (doc, values) in docs.iter().zip(rows) {
            let landed = source
                .put(values, StrictPutMode::Insert { if_absent: false })
                .await
                .map_err(|e| conversion_refused(name, "strict", &doc.id, e))?;
            // The row's R-tree entries derive as every strict write derives
            // them. Its vector nodes derive with the candidate below.
            #[cfg(all(feature = "columnar", feature = "spatial"))]
            if geometry {
                let derived = strict_derived(
                    &crs,
                    name,
                    &schema.columns,
                    &statement_rows(landed.as_slice()),
                    DerivedEntries::Spatial,
                    || ordinal,
                )
                .map_err(|e| conversion_refused(name, "strict", &doc.id, e))?;
                steps.extend(derived.spatial);
            }
            #[cfg(not(all(feature = "columnar", feature = "spatial")))]
            let _ = landed;
        }
        // The R-tree takes each row's geometries after the documents' entries leave.
        #[cfg(feature = "spatial")]
        spatial.stage(steps)?;
        #[cfg(feature = "fts")]
        let extra_text = {
            let text_removals: Vec<(String, TextStamp)> = docs
                .iter()
                .filter(|doc| !landing.ids.contains(doc.id.as_str()))
                .map(|doc| (doc.id.clone(), TextStamp::transient(ordinal)))
                .collect();
            if text_removals.is_empty() {
                BTreeMap::new()
            } else {
                BTreeMap::from([(name.to_owned(), text_removals)])
            }
        };
        #[cfg(not(feature = "fts"))]
        let _ = ordinal;
        let candidates = BTreeMap::from([(name.to_owned(), source.into_candidate())]);
        let strict_rows = prepare_block_strict_with_removals(
            self,
            permit,
            candidates,
            row_lock,
            #[cfg(feature = "vector")]
            Some(&mut vectors),
            #[cfg(feature = "fts")]
            extra_text,
        )
        .await?;

        let mut commit = history.prepare_without_derived(self, name)?;
        // The sparse clear comes first, so the rows' sparse writes land after it.
        commit.writes.extend(sparse.take_writes());
        #[cfg(feature = "vector")]
        let (vector_writes, vector_sources, lease) = vectors.into_parts();
        #[cfg(feature = "vector")]
        commit.writes.extend(vector_writes);
        #[cfg(feature = "vector")]
        commit.retained_guards.push(Box::new(lease));
        #[cfg(not(feature = "vector"))]
        let vector_sources: Option<()> = None;
        commit.guards.push(build);
        #[cfg(feature = "spatial")]
        commit.writes.extend(spatial.take_writes()?);
        #[cfg(feature = "spatial")]
        commit.chain_finalizer(Box::new(spatial));
        commit.writes.extend(landing.metadata);
        drop(landing.ids);
        // The sparse clear exposes before the rows' derived entries do.
        let mut commit = commit.with_publication(vec![
            AnyPublication::new(sparse),
            AnyPublication::new(vector_sources),
            AnyPublication::new(crate::storage::snapshot::StructuralEpochBump::new(
                &self.fts_state.commits.snapshots,
                name,
            )),
        ]);
        match strict_rows {
            BlockStrict::Changed(changed) => commit.absorb_source(*changed)?,
            BlockStrict::Unchanged(row_lock) => commit.retained_guards.push(Box::new(row_lock)),
        }
        commit.execute().await?;
        self.remove_schema_version(name);
        self.forget_field_rules(name)?;
        Ok(())
    }
}

#[cfg(all(test, not(target_arch = "wasm32")))]
mod tests {
    //! A collection converted to strict answers every search with each row
    //! once, under its row id, before and after a reopen. A refused
    //! conversion leaves the documents and their entries whole.

    use nodedb_client::NodeDb;
    use nodedb_types::document::Document;
    use nodedb_types::value::Value;

    use super::super::test_support::{
        Db, geometry, meta_type, open, row_count, sorted, spatial_hits, sql, strict_ids, text_hits,
        vector, vector_ids,
    };

    const TO_STRICT: &str = "CONVERT COLLECTION places TO strict \
        (id BIGINT NOT NULL PRIMARY KEY, title TEXT, loc GEOMETRY, emb VECTOR(2))";

    /// Documents `a` and `b`, each with a geometry, a vector and the
    /// entries a vector and a spatial insert derive under its id. Only `a`
    /// has a title.
    async fn seed_documents(db: &Db) {
        sql(db, "CREATE COLLECTION places").await;
        for (doc_id, id, title, at, emb) in [
            ("a", 1, Some("rust guide"), 10.0, [1.0, 0.0]),
            ("b", 2, None, 50.0, [0.0, 1.0]),
        ] {
            let mut doc = Document::new(doc_id);
            doc.set("id", Value::Integer(id));
            if let Some(title) = title {
                doc.set("title", Value::String(title.into()));
            }
            doc.set("loc", Value::Geometry(geometry(at)));
            doc.set("emb", vector(emb));
            db.document_put("places", doc).await.expect("document");
            db.vector_insert_field("places", "emb", doc_id, &emb, None)
                .await
                .expect("vector");
            db.spatial_insert("places", "loc", doc_id, &geometry(at))
                .await
                .expect("spatial");
        }
    }

    /// Only the strict collection holds `places`, and every search answers
    /// each of its two rows once, under its row id.
    async fn assert_strict_only(db: &Db) {
        let ids = strict_ids(db, "places");
        assert!(db.strict.schema("places").is_some(), "strict lost it");
        assert!(
            db.crdt
                .lock()
                .expect("crdt lock")
                .list_ids("places")
                .is_empty(),
            "a document stayed"
        );
        assert_eq!(row_count(db, "places").await, 2);
        assert_eq!(spatial_hits(db, "places", 10.0), vec![ids[0].clone()]);
        assert_eq!(spatial_hits(db, "places", 50.0), vec![ids[1].clone()]);
        assert_eq!(vector_ids(db, "places"), sorted(ids));
        assert_eq!(text_hits(db, "places").await, 1, "one row is about rust");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_converted_collection_is_strict_only_and_found_once() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("strict.pagedb");
        {
            let db = open(&path).await;
            seed_documents(&db).await;
            assert_eq!(spatial_hits(&db, "places", 10.0), vec!["a".to_string()]);
            assert_eq!(vector_ids(&db, "places"), vec!["a", "b"]);
            assert_eq!(text_hits(&db, "places").await, 1);

            sql(&db, TO_STRICT).await;
            assert_strict_only(&db).await;
            db.shutdown().await;
        }
        let db = open(&path).await;
        assert_strict_only(&db).await;
        db.shutdown().await;
    }

    /// Document `b` has no title, so a target with a NOT NULL title refuses
    /// it. Nothing lands, and the documents keep every entry.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_refused_conversion_leaves_the_documents_whole() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("refused.pagedb");
        let db = open(&path).await;
        seed_documents(&db).await;

        db.execute_sql(
            "CONVERT COLLECTION places TO strict \
             (id BIGINT NOT NULL PRIMARY KEY, title TEXT NOT NULL, loc GEOMETRY, emb VECTOR(2))",
            &[],
        )
        .await
        .expect_err("a document with no title refuses the conversion");

        assert!(db.strict.schema("places").is_none());
        assert_eq!(meta_type(&db, "places").await.as_deref(), Some("document"));
        assert_eq!(
            sorted(db.crdt.lock().expect("crdt lock").list_ids("places")),
            vec!["a", "b"]
        );
        assert_eq!(spatial_hits(&db, "places", 10.0), vec!["a".to_string()]);
        assert_eq!(spatial_hits(&db, "places", 50.0), vec!["b".to_string()]);
        assert_eq!(vector_ids(&db, "places"), vec!["a", "b"]);
        assert_eq!(text_hits(&db, "places").await, 1);
        db.shutdown().await;
    }
}
