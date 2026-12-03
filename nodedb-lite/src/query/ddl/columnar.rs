//! DDL handlers for columnar collection operations.

use nodedb_types::result::QueryResult;
use nodedb_types::value::Value;

use crate::error::LiteError;
use crate::query::engine::LiteQueryEngine;
use crate::storage::engine::StorageEngine;

use super::composite_key::declared_key_columns;
use super::identity::with_columnar_identity;
use super::parser::parse_columns;

impl<S: StorageEngine> LiteQueryEngine<S> {
    /// Handle: CREATE COLLECTION <name> (<col_defs>) WITH storage = 'columnar'
    pub(in crate::query) async fn handle_create_columnar(
        &self,
        sql: &str,
        name: &str,
        bitemporal: bool,
    ) -> Result<QueryResult, LiteError> {
        // Reuse the same parser as strict — column defs are the same syntax.
        let columns = parse_columns(sql)?;

        // Every declared key column, in schema order. Two or more form a
        // composite key, which a columnar or spatial collection keys by.
        let declared_primary_key = declared_key_columns(&columns);

        // Preserve declarations while resolving the collection identity.
        let mut columnar_schema =
            nodedb_types::columnar::ColumnarSchema::new(with_columnar_identity(columns))?;

        // Determine profile from SQL (plain by default).
        let upper = sql.to_uppercase();
        let profile = if upper.contains("PROFILE") && upper.contains("SPATIAL") {
            // Find the geometry column.
            let geom_col = columnar_schema
                .columns
                .iter()
                .find(|c| matches!(c.column_type, nodedb_types::columnar::ColumnType::Geometry))
                .map(|c| c.name.clone())
                .unwrap_or_default();

            // Auto-add hidden _geohash column for Point proximity queries.
            let has_geohash = columnar_schema.columns.iter().any(|c| c.name == "_geohash");
            if !has_geohash {
                columnar_schema
                    .columns
                    .push(nodedb_types::columnar::ColumnDef::nullable(
                        "_geohash",
                        nodedb_types::columnar::ColumnType::String,
                    ));
            }

            nodedb_types::columnar::ColumnarProfile::Spatial {
                geometry_column: geom_col,
                auto_rtree: true,
                auto_geohash: true,
            }
        } else {
            nodedb_types::columnar::ColumnarProfile::Plain
        };

        // Derive the exact engine type for the sync descriptor: the spatial
        // profile registers on Origin as a spatial collection (R-tree), the
        // plain profile as columnar. Capture the column list before the schema
        // is moved into the engine.
        let collection_type = match &profile {
            nodedb_types::columnar::ColumnarProfile::Spatial {
                geometry_column, ..
            } => nodedb_types::collection::CollectionType::spatial(geometry_column.as_str()),
            _ => nodedb_types::collection::CollectionType::columnar(),
        };
        let fields: Vec<(String, String)> = columnar_schema
            .columns
            .iter()
            .map(|c| (c.name.clone(), c.column_type.to_string()))
            .collect();

        self.columnar
            .create_collection(name, columnar_schema, profile, bitemporal)
            .await?;

        self.register_columnar_collection(name);

        // Persist a CollectionMeta so the sync layer can announce this
        // lite-only collection to Origin (columnar/spatial creates otherwise
        // leave no metadata for `get_collection_meta` to read).
        self.persist_engine_collection_meta(
            name,
            collection_type,
            fields,
            bitemporal,
            declared_primary_key,
        )
        .await?;
        self.fts_state.commits.snapshots.bump_structural(name);

        Ok(QueryResult {
            columns: vec!["result".into()],
            rows: vec![vec![Value::String(format!(
                "columnar collection '{name}' created"
            ))]],
            rows_affected: 0,
            command: None,
        })
    }

    /// Handle: DROP COLLECTION <name> (for columnar collections).
    ///
    /// The drop runs under write admission. The collection's sparse entries
    /// with their source rows leave in the catalog removal's batch.
    pub(in crate::query) async fn handle_drop_columnar(
        &self,
        name: &str,
    ) -> Result<QueryResult, LiteError> {
        use crate::nodedb::LockExt;

        let guard = self.fts_state.admit_mutation().await?;
        let result: Result<(), LiteError> = async {
            self.fts_state
                .persist_collection_tombstone(&*self.storage, name, guard.permit())
                .await?;
            let mut sparse = crate::engine::sparse_vector::clear::PreparedSparseClear::prepare(
                &self.sparse_state,
                self.storage.as_ref(),
                &[name],
            )
            .await?;
            let writes = sparse.take_writes();
            self.columnar
                .drop_collection_with(name, writes, sparse, Some(guard.permit()))
                .await?;
            self.remove_engine_collection_meta(name).await?;
            self.fts_state
                .manager
                .lock_or_recover()
                .drop_collection(name)?;
            self.fts_state.commits.snapshots.bump_structural(name);
            Ok(())
        }
        .await;
        guard.finish(result)?;

        Ok(QueryResult {
            columns: vec!["result".into()],
            rows: vec![vec![Value::String(format!(
                "columnar collection '{name}' dropped"
            ))]],
            rows_affected: 0,
            command: None,
        })
    }
}
