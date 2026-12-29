// SPDX-License-Identifier: Apache-2.0

//! Columnar row deletes through the public API, with their derived entries.

use nodedb_types::error::NodeDbResult;
use nodedb_types::value::Value;

use crate::nodedb::core::types::NodeDbLite;
use crate::storage::engine::StorageEngine;

impl<S: StorageEngine> NodeDbLite<S> {
    /// Delete the current row of `pk` from a columnar collection, with its
    /// R-tree entries, its vector nodes and its text entries.
    ///
    /// `pk` is the one primary-key value, or a `Value::Array` of every
    /// component of a composite key in schema order. The row ends at one
    /// system-time ordinal drawn under write admission, and stays as history
    /// until a purge removes it. The row, its R-tree source rows and its
    /// vector sources commit in one storage batch. The text entries leave
    /// after it commits.
    ///
    /// Returns whether a current row ended. A timeseries collection refuses
    /// with `BadRequest`: it is append-only.
    pub async fn columnar_delete(&self, collection: &str, pk: &Value) -> NodeDbResult<bool> {
        #[cfg(not(feature = "sql"))]
        {
            let _ = (collection, pk);
            Err(crate::error::LiteError::EngineNotCompiled {
                engine: "sql",
                feature: "sql",
            }
            .into())
        }
        #[cfg(feature = "sql")]
        {
            crate::nodedb::collection::check_user_collection(collection)?;
            let guard = self.fts_state.admit_mutation().await?;
            let result: NodeDbResult<bool> = async {
                let stamp = crate::runtime::next_system_ordinal(guard.ordinal_admission());
                let ended = crate::query::columnar_ops::writes::delete_rows(
                    &self.query_engine,
                    guard.permit(),
                    collection,
                    std::slice::from_ref(pk),
                    stamp,
                )
                .await?;
                Ok(ended > 0)
            }
            .await;
            guard.finish(result)
        }
    }
}

#[cfg(test)]
mod tests {
    use nodedb_client::NodeDb;
    use nodedb_types::BoundingBox;
    use nodedb_types::columnar::{ColumnDef, ColumnType, ColumnarProfile, ColumnarSchema};
    use nodedb_types::geometry::{Geometry, SridGeometry};
    use nodedb_types::value::Value;

    use crate::{NodeDbLite, PagedbStorageMem};

    fn row(id: i64, x: f64, y: f64) -> Vec<Value> {
        vec![
            Value::Integer(id),
            Value::Geometry(SridGeometry::wgs84(Geometry::point(x, y))),
            Value::String(format!("row {id}")),
        ]
    }

    fn hits(db: &NodeDbLite<PagedbStorageMem>, x: f64, y: f64) -> Vec<String> {
        let spatial = db.spatial.lock().expect("spatial lock");
        let bbox = BoundingBox::new(x - 1.0, y - 1.0, x + 1.0, y + 1.0);
        spatial
            .search("places", "loc", &bbox)
            .into_iter()
            .filter_map(|e| spatial.doc_id_for_entry(e.id).map(str::to_string))
            .collect()
    }

    async fn open_places() -> std::sync::Arc<NodeDbLite<PagedbStorageMem>> {
        let storage = PagedbStorageMem::open_in_memory().await.expect("storage");
        let db = NodeDbLite::open(storage).await.expect("open");
        let schema = ColumnarSchema::new(vec![
            ColumnDef::required("id", ColumnType::Int64).with_primary_key(),
            ColumnDef::nullable("loc", ColumnType::Geometry),
            ColumnDef::nullable("body", ColumnType::String),
        ])
        .expect("schema");
        db.columnar
            .create_collection("places", schema, ColumnarProfile::Plain, false)
            .await
            .expect("create");
        db
    }

    /// The API delete ends the row and removes the R-tree entry the insert
    /// staged. A second delete of the same key ends nothing.
    #[tokio::test]
    async fn columnar_delete_removes_the_rows_r_tree_entry() {
        let db = open_places().await;
        db.columnar_insert("places", &row(1, 10.0, 20.0))
            .await
            .expect("insert");
        let storage_id = db
            .columnar
            .storage_id_for_key("places", &[Value::Integer(1)])
            .expect("canonical identity");
        assert_eq!(hits(&db, 10.0, 20.0), vec![storage_id]);

        assert!(
            db.columnar_delete("places", &Value::Integer(1))
                .await
                .expect("delete")
        );
        assert!(
            hits(&db, 10.0, 20.0).is_empty(),
            "the entry left with its row"
        );
        assert_eq!(db.columnar.live_row_count("places").expect("count"), 0);
        assert!(
            !db.columnar_delete("places", &Value::Integer(1))
                .await
                .expect("second delete"),
            "a deleted key has no current row"
        );
    }

    /// A SQL DELETE removes the R-tree entry of a row the API inserted.
    #[tokio::test]
    async fn sql_delete_removes_the_rows_r_tree_entry() {
        let db = open_places().await;
        db.columnar_insert("places", &row(2, 30.0, 40.0))
            .await
            .expect("insert");
        assert_eq!(hits(&db, 30.0, 40.0).len(), 1);

        db.execute_sql("DELETE FROM places WHERE id = 2", &[])
            .await
            .expect("sql delete");
        assert!(
            hits(&db, 30.0, 40.0).is_empty(),
            "the entry left with its row"
        );
        assert_eq!(db.columnar.live_row_count("places").expect("count"), 0);
    }
}
