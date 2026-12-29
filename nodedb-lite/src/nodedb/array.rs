//! Public array-engine methods on `NodeDbLite`.
//!
//! The array engine is locked via the `tokio::sync::Mutex` held in `NodeDbLite`.
//! Every write goes through the local array writer, which records it for sync.

use nodedb_array::query::slice::DimRange;
use nodedb_array::schema::ArraySchema;
use nodedb_array::tile::cell_payload::CellPayload;
use nodedb_array::types::cell_value::value::CellValue;
use nodedb_array::types::coord::value::CoordValue;
use nodedb_types::error::{NodeDbError, NodeDbResult};

use crate::engine::array::engine::CellWrite;
use crate::engine::array::local_write::LocalArrayWriter;
use crate::engine::array::published::array_state_for_read;
use crate::error::LiteError;
use crate::storage::engine::StorageEngine;

use super::core::NodeDbLite;

impl<S: StorageEngine> NodeDbLite<S> {
    /// The writer every array write of this API goes through. It records
    /// each write for sync when `sync_enabled` is true, as a SQL array write does.
    pub(crate) fn array_writer(&self) -> LocalArrayWriter<'_, S> {
        LocalArrayWriter {
            state: &self.array_state,
            storage: &self.storage,
            commits: &self.fts_state.commits,
            #[cfg(all(not(target_arch = "wasm32"), feature = "sql"))]
            outbound: self.query_engine.array_outbound.as_deref(),
            #[cfg(all(not(target_arch = "wasm32"), not(feature = "sql")))]
            outbound: None,
        }
    }

    /// Create a new ND sparse array with the given schema.
    ///
    /// Returns an error if an array named `name` already exists.
    pub async fn create_array(&self, name: &str, schema: ArraySchema) -> NodeDbResult<()> {
        // This API takes no retention policy. `CREATE ARRAY ... WITH
        // (audit_retain_ms = ...)` sets one through SQL.
        self.array_writer()
            .create_array(name, schema, None, None)
            .await
            .map_err(NodeDbError::from)
    }

    /// Write a cell into array `name` at `coord`.
    ///
    /// `system_from_ms` is the bitemporal system time (typically `now()`).
    /// `valid_from_ms` / `valid_until_ms` are the valid-time bounds
    /// (`OPEN_UPPER` = open-ended, no expiry).
    pub async fn array_put_cell(
        &self,
        name: &str,
        coord: Vec<CoordValue>,
        attrs: Vec<CellValue>,
        system_from_ms: i64,
        valid_from_ms: i64,
        valid_until_ms: i64,
    ) -> NodeDbResult<()> {
        let cell = CellWrite {
            coord,
            attrs,
            system_from_ms,
            valid_from_ms,
            valid_until_ms,
        };
        self.array_writer()
            .put_cells(name, vec![cell])
            .await
            .map(|_| ())
            .map_err(NodeDbError::from)
    }

    /// Slice query: return all live cells whose coordinates fall within
    /// `ranges` at or before `as_of_system_ms` (defaults to `i64::MAX` for
    /// the current live snapshot).
    pub async fn array_slice(
        &self,
        name: &str,
        ranges: Vec<Option<DimRange>>,
        as_of_system_ms: Option<i64>,
    ) -> NodeDbResult<Vec<CellPayload>> {
        let sys = as_of_system_ms.unwrap_or(i64::MAX);
        let state = array_state_for_read(&self.array_state, name)
            .await
            .map_err(NodeDbError::from)?
            .ok_or_else(|| {
                NodeDbError::from(LiteError::BadRequest {
                    detail: format!("array '{name}' not found"),
                })
            })?;
        state
            .slice(&self.storage, name, ranges, sys)
            .await
            .map_err(NodeDbError::from)
    }

    /// Read the most recent live payload for `coord` at or before
    /// `as_of_system_ms`. Returns `None` if not found, tombstoned, or erased.
    pub async fn array_read_coord(
        &self,
        name: &str,
        coord: &[CoordValue],
        as_of_system_ms: Option<i64>,
    ) -> NodeDbResult<Option<CellPayload>> {
        let sys = as_of_system_ms.unwrap_or(i64::MAX);
        let state = array_state_for_read(&self.array_state, name)
            .await
            .map_err(NodeDbError::from)?
            .ok_or_else(|| {
                NodeDbError::from(LiteError::BadRequest {
                    detail: format!("array '{name}' not found"),
                })
            })?;
        state
            .read_coord(&self.storage, name, coord, sys)
            .await
            .map_err(NodeDbError::from)
    }

    /// Soft-delete a cell by writing a tombstone version at `system_from_ms`.
    ///
    /// The cell is still visible AS-OF any system time < `system_from_ms`.
    pub async fn array_delete_cell(
        &self,
        name: &str,
        coord: Vec<CoordValue>,
        system_from_ms: i64,
    ) -> NodeDbResult<()> {
        self.array_writer()
            .delete_cells(name, vec![coord], system_from_ms)
            .await
            .map(|_| ())
            .map_err(NodeDbError::from)
    }

    /// GDPR erasure: write the `0xFE` sentinel and flush to disk.
    ///
    /// After this call `array_read_coord` returns `None` for the erased
    /// coordinate at any `system_as_of >= system_from_ms`, and the raw
    /// payload bytes are not present on disk.
    pub async fn array_gdpr_erase_cell(
        &self,
        name: &str,
        coord: Vec<CoordValue>,
        system_from_ms: i64,
    ) -> NodeDbResult<()> {
        self.array_writer()
            .erase_cell(name, coord, system_from_ms)
            .await
            .map_err(NodeDbError::from)
    }

    /// Flush any pending memtable data for `name` to a durable segment.
    pub async fn array_flush(&self, name: &str) -> NodeDbResult<()> {
        self.fts_state
            .commits
            .check_writable("array_flush")
            .map_err(NodeDbError::from)?;
        self.array_state
            .lock()
            .await
            .flush(&self.storage, name)
            .await
            .map_err(NodeDbError::from)
    }

    /// Return the current schema HLC for `name` from the local schema registry.
    ///
    /// Used by tests that need to construct `ArrayOpHeader::schema_hlc` values
    /// matching the locally registered schema.
    #[cfg(not(target_arch = "wasm32"))]
    pub fn array_schema_hlc(&self, name: &str) -> Option<nodedb_array::sync::hlc::Hlc> {
        self.array_schemas.schema_hlc(name)
    }
}

#[cfg(all(test, not(target_arch = "wasm32")))]
mod tests {
    use nodedb_array::types::cell_value::value::CellValue;
    use nodedb_array::types::coord::value::CoordValue;
    use nodedb_client::NodeDb;

    use crate::config::LiteConfig;
    use crate::nodedb::NodeDbLite;
    use crate::storage::pagedb_storage::PagedbStorageMem;
    use crate::sync::SyncDelegate;

    #[tokio::test]
    async fn array_writes_do_not_queue_when_sync_disabled() {
        let storage = PagedbStorageMem::open_in_memory().await.unwrap();
        let db = NodeDbLite::open_with_config(
            storage,
            LiteConfig {
                sync_enabled: false,
                ..LiteConfig::default()
            },
        )
        .await
        .unwrap();
        db.execute_sql(
            "CREATE ARRAY grid DIMS (x INT64 [0..100]) ATTRS (v INT64) TILE_EXTENTS (10)",
            &[],
        )
        .await
        .unwrap();
        db.execute_sql("INSERT INTO ARRAY grid COORDS (1) VALUES (10)", &[])
            .await
            .unwrap();
        db.array_put_cell(
            "grid",
            vec![CoordValue::Int64(2)],
            vec![CellValue::Int64(20)],
            1,
            0,
            nodedb_types::OPEN_UPPER,
        )
        .await
        .unwrap();
        db.execute_sql("DELETE FROM ARRAY grid WHERE COORDS IN ((1))", &[])
            .await
            .unwrap();
        assert!(db.pending_array_ops(None, 1_000).await.unwrap().is_empty());
        assert!(db.array_schema_hlc("grid").is_none());
    }
}
