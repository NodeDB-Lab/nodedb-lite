// SPDX-License-Identifier: Apache-2.0
//! CONVERT COLLECTION <name> TO columnar (<col_defs>).
//!
//! Each converted row commits with the R-tree entries of its GEOMETRY
//! columns and the vector nodes of its VECTOR columns. Once every row
//! lands, one batch retires the source with the entries its rows derive,
//! moves the sparse entries to the row ids, and writes the columnar
//! collection metadata. Only the columnar collection then holds the name.

use nodedb_types::collection::CollectionType;
use nodedb_types::columnar::{ColumnarProfile, ColumnarSchema, StrictSchema};
use nodedb_types::result::QueryResult;
use nodedb_types::value::Value;

use crate::engine::columnar::store::key_of_row;
use crate::engine::fts::coordinator::TextMutationPermit;
use crate::engine::fts::manager::TextStamp;
use crate::error::LiteError;
use crate::query::columnar_ops::writes::{delete_rows, insert_row};
use crate::query::engine::LiteQueryEngine;
use crate::query::text_index::index_columnar_rows;
use crate::storage::engine::{StorageEngine, WriteOp};

use super::super::composite_key::declared_key_columns;
use super::super::engine_meta::engine_collection_meta_ops;
use super::retire::Landing;
use super::schema::{conversion_refused, parse_convert_sql};
use super::source::ConvertSource;

impl<S: StorageEngine> LiteQueryEngine<S> {
    /// Handle: CONVERT COLLECTION <name> TO columnar (<col_defs>)
    pub(in crate::query) async fn handle_convert_to_columnar(
        &self,
        sql: &str,
    ) -> Result<QueryResult, LiteError> {
        let (source_name, target_schema) = parse_convert_sql(sql, "columnar")?;
        crate::nodedb::collection::check_user_collection(&source_name)?;
        self.convert_to_columnar(&source_name, target_schema).await
    }

    /// Convert `source_name` (CRDT or strict) to a plain columnar collection
    /// under `target_schema`. The source store is detected by probing the
    /// CRDT store first, then the strict store.
    ///
    /// All or nothing: a row the columnar engine refuses, or a refused
    /// retirement of the source, rolls the new columnar collection back and
    /// leaves the source whole.
    pub(in crate::query) async fn convert_to_columnar(
        &self,
        source_name: &str,
        target_schema: StrictSchema,
    ) -> Result<QueryResult, LiteError> {
        let guard = self.fts_state.admit_mutation().await?;
        let result = self
            .convert_to_columnar_admitted(guard.permit(), source_name, target_schema)
            .await;
        guard.finish(result)
    }

    pub(in crate::query) async fn convert_to_columnar_admitted(
        &self,
        permit: &TextMutationPermit,
        source_name: &str,
        target_schema: StrictSchema,
    ) -> Result<QueryResult, LiteError> {
        self.refuse_composite_source(source_name).await?;
        crate::engine::fts::checkpoint::persist_checkpoint_incomplete(&*self.storage).await?;
        if self
            .fts_state
            .manager
            .lock()
            .map_err(|_| LiteError::LockPoisoned)?
            .declaration_for(source_name)
            .is_some()
        {
            return Err(LiteError::Unsupported {
                detail: format!(
                    "CONVERT COLLECTION '{source_name}' TO columnar retains an active SEARCH INDEX: DROP SEARCH INDEX first"
                ),
            });
        }

        let columnar_schema = ColumnarSchema::new(target_schema.columns)
            .map_err(|e| LiteError::Query(e.to_string()))?;

        // Read from CRDT or strict.
        let source = self
            .read_convert_source(source_name, &columnar_schema.columns)
            .await?;
        let rows = &source.rows;
        let metadata = columnar_metadata(source_name, &columnar_schema)?;

        // Create columnar collection.
        self.columnar
            .create_collection_admitted(
                source_name,
                columnar_schema,
                ColumnarProfile::Plain,
                false,
                Some(permit),
            )
            .await?;

        // Insert rows, one commit each, with the entries each row derives.
        // Each row draws its ordinal right before its own commit, so no
        // commit publishes a later row's ordinal.
        for (n, row) in rows.iter().enumerate() {
            let stamp = crate::runtime::next_system_ordinal(permit.ordinal_admission());
            if let Err(e) = insert_row(self, permit, source_name, row.clone(), stamp).await {
                let landed = rows.get(..n).unwrap_or_default();
                self.drop_converted_columnar(permit, source_name, landed)
                    .await?;
                return Err(conversion_refused(
                    source_name,
                    "columnar",
                    &format!("#{n}"),
                    e,
                ));
            }
        }

        // The source leaves in one batch with the entries its rows derive
        // and every index on it. The same batch moves the sparse entries to
        // the row ids and writes the columnar metadata. A refused batch
        // rolls the columnar collection back and leaves the source whole.
        let stamp = match self
            .land_converted_rows(permit, source_name, &source, metadata)
            .await
        {
            Ok(stamp) => stamp,
            Err(e) => {
                self.drop_converted_columnar(permit, source_name, rows)
                    .await?;
                return Err(e);
            }
        };

        // The rows are columnar rows: their text is indexed under the
        // columnar row ids. Columnar text keeps no history.
        self.fts_state
            .manager
            .lock()
            .map_err(|_| LiteError::LockPoisoned)?
            .drop_collection(source_name)?;
        index_columnar_rows(
            self,
            source_name,
            rows.iter().map(Vec::as_slice),
            TextStamp::transient(stamp),
        )?;

        self.register_columnar_collection(source_name);
        self.set_schema_version(source_name, 1);
        self.fts_state
            .commits
            .snapshots
            .bump_structural(source_name);

        let converted = rows.len() as u64;
        Ok(QueryResult {
            columns: vec!["result".into()],
            rows: vec![vec![Value::String(format!(
                "converted {converted} rows to columnar '{source_name}'"
            ))]],
            rows_affected: converted,
            command: None,
        })
    }

    /// Retire `source`, whose rows landed as the columnar rows of `name`.
    /// The retirement's batch moves the sparse entries to the row ids and
    /// writes `metadata`. Returns the ordinal that batch publishes.
    async fn land_converted_rows(
        &self,
        permit: &TextMutationPermit,
        name: &str,
        source: &ConvertSource,
        metadata: Vec<WriteOp>,
    ) -> Result<i64, LiteError> {
        // A plain columnar collection keeps every column public.
        let schema = self
            .columnar
            .schema(name)?
            .ok_or_else(|| LiteError::collection_not_found("columnar", name))?;
        let ids = source
            .rows
            .iter()
            .map(|row| self.columnar.storage_id_for_row(name, row))
            .collect::<Result<Vec<_>, LiteError>>()?;
        let sparse_rows: Vec<(&str, Option<Value>)> = ids
            .iter()
            .zip(&source.rows)
            .map(|(id, row)| {
                let fields = schema
                    .columns
                    .iter()
                    .zip(row)
                    .map(|(column, value)| (column.name.clone(), value.clone()))
                    .collect();
                (id.as_str(), Some(Value::Object(fields)))
            })
            .collect();
        let landing = Landing {
            ids: ids.iter().map(String::as_str).collect(),
            sparse_rows: &sparse_rows,
            metadata,
        };
        self.retire_converted_source(permit, name, source, landing)
            .await
    }

    /// Roll back a refused conversion of `name`: end `landed`, the rows that
    /// committed, with their R-tree entries and vector nodes, then drop the
    /// columnar collection.
    ///
    /// The ended rows take only the entries they derived, so an entry of
    /// the source collection stays.
    async fn drop_converted_columnar(
        &self,
        permit: &TextMutationPermit,
        name: &str,
        landed: &[Vec<Value>],
    ) -> Result<(), LiteError> {
        if !landed.is_empty() {
            let schema = self
                .columnar
                .schema(name)?
                .ok_or_else(|| LiteError::collection_not_found("columnar", name))?;
            let keys: Vec<Value> = landed
                .iter()
                .map(|row| key_of_row(&schema.columns, row))
                .collect();
            let stamp = crate::runtime::next_system_ordinal(permit.ordinal_admission());
            delete_rows(self, permit, name, &keys, stamp).await?;
        }
        self.columnar
            .drop_collection_admitted(name, Some(permit))
            .await
    }
}

/// The writes of the `CollectionMeta` a columnar collection `name` under
/// `schema` persists, as `CREATE COLLECTION ... WITH storage = 'columnar'`
/// persists it. They replace the source's meta, so the catalog and the sync
/// announce read the collection as columnar.
fn columnar_metadata(name: &str, schema: &ColumnarSchema) -> Result<Vec<WriteOp>, LiteError> {
    let fields = schema
        .columns
        .iter()
        .map(|column| (column.name.clone(), column.column_type.to_string()))
        .collect();
    let declared_primary_key = declared_key_columns(&schema.columns);
    engine_collection_meta_ops(
        name,
        CollectionType::columnar(),
        fields,
        false,
        declared_primary_key,
    )
}

#[cfg(all(test, not(target_arch = "wasm32")))]
mod tests {
    //! A converted collection is columnar only, before and after a reopen.
    //! A refused conversion leaves its source whole.

    use nodedb_client::NodeDb;
    use nodedb_types::document::Document;
    use nodedb_types::value::Value;

    use super::super::test_support::{
        Db, geometry, meta_type, open, place, row_count, seed_strict, sorted, spatial_hits, sql,
        strict_ids, text_hits, vector, vector_ids,
    };

    const TO_COLUMNAR: &str =
        "(id BIGINT NOT NULL PRIMARY KEY, title TEXT, loc GEOMETRY, emb VECTOR(2))";

    fn columnar_ids(db: &Db, collection: &str) -> Vec<String> {
        [1, 2]
            .map(|id| {
                db.columnar
                    .storage_id_for_key(collection, &[Value::Integer(id)])
                    .expect("columnar id")
            })
            .to_vec()
    }

    /// Only the columnar collection holds `collection`, and every search
    /// answers each of its two rows once, under its columnar id.
    async fn assert_columnar_only(db: &Db, collection: &str) {
        let ids = columnar_ids(db, collection);
        assert!(db.strict.schema(collection).is_none(), "strict lists it");
        assert!(
            db.crdt
                .lock()
                .expect("crdt lock")
                .list_ids(collection)
                .is_empty(),
            "a document stayed"
        );
        assert!(db.columnar.schema(collection).expect("schema").is_some());
        assert_eq!(meta_type(db, collection).await.as_deref(), Some("columnar"));
        assert_eq!(row_count(db, collection).await, 2);
        assert_eq!(spatial_hits(db, collection, 10.0), vec![ids[0].clone()]);
        assert_eq!(spatial_hits(db, collection, 50.0), vec![ids[1].clone()]);
        assert_eq!(vector_ids(db, collection), sorted(ids));
        assert_eq!(text_hits(db, collection).await, 1);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_converted_strict_collection_is_columnar_only() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("strict.pagedb");
        {
            let db = open(&path).await;
            seed_strict(&db).await;
            let source = strict_ids(&db, "places");
            assert_eq!(spatial_hits(&db, "places", 10.0), vec![source[0].clone()]);
            assert_eq!(vector_ids(&db, "places"), sorted(source));
            assert_eq!(text_hits(&db, "places").await, 1);

            sql(
                &db,
                &format!("CONVERT COLLECTION places TO columnar {TO_COLUMNAR}"),
            )
            .await;
            assert_columnar_only(&db, "places").await;
            db.shutdown().await;
        }
        let db = open(&path).await;
        assert_columnar_only(&db, "places").await;
        db.shutdown().await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_converted_schemaless_collection_is_columnar_only() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("schemaless.pagedb");
        {
            let db = open(&path).await;
            sql(&db, "CREATE COLLECTION places").await;
            for (doc_id, id, title, at, emb) in [
                ("a", 1, "rust guide", 10.0, [1.0, 0.0]),
                ("b", 2, "go notes", 50.0, [0.0, 1.0]),
            ] {
                let mut doc = Document::new(doc_id);
                doc.set("id", Value::Integer(id));
                doc.set("title", Value::String(title.into()));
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
            assert_eq!(spatial_hits(&db, "places", 10.0), vec!["a".to_string()]);
            assert_eq!(vector_ids(&db, "places"), vec!["a", "b"]);
            assert_eq!(meta_type(&db, "places").await.as_deref(), Some("document"));

            sql(
                &db,
                &format!("CONVERT COLLECTION places TO columnar {TO_COLUMNAR}"),
            )
            .await;
            assert_columnar_only(&db, "places").await;
            db.shutdown().await;
        }
        let db = open(&path).await;
        assert_columnar_only(&db, "places").await;
        db.shutdown().await;
    }

    /// Row 2 has no title, so a target keyed by the title refuses it after
    /// row 1 lands. The rollback leaves the strict source whole.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_refused_conversion_leaves_the_source_usable() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("refused.pagedb");
        let db = open(&path).await;
        seed_strict(&db).await;
        let source = strict_ids(&db, "places");

        db.execute_sql(
            "CONVERT COLLECTION places TO columnar \
             (title TEXT NOT NULL PRIMARY KEY, id BIGINT, loc GEOMETRY, emb VECTOR(2))",
            &[],
        )
        .await
        .expect_err("a row with no title refuses the conversion");

        assert!(db.strict.schema("places").is_some());
        assert!(db.columnar.schema("places").expect("schema").is_none());
        assert_eq!(meta_type(&db, "places").await, None);
        assert_eq!(row_count(&db, "places").await, 2);
        assert_eq!(spatial_hits(&db, "places", 10.0), vec![source[0].clone()]);
        assert_eq!(spatial_hits(&db, "places", 50.0), vec![source[1].clone()]);
        assert_eq!(vector_ids(&db, "places"), sorted(source));
        assert_eq!(text_hits(&db, "places").await, 1);
        db.strict_insert("places", &place(3, Some("rust again"), 90.0, [1.0, 1.0]))
            .await
            .expect("the source takes a write");
        assert_eq!(text_hits(&db, "places").await, 2);
        db.shutdown().await;
    }
}
