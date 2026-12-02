// SPDX-License-Identifier: Apache-2.0

//! Locally originated array writes and their sync record.
//!
//! The `NodeDbLite` array API and the SQL path both write through
//! [`LocalArrayWriter`], so a write reaches peers the same way from either.
//! Each method applies the write to the engine, then records it for sync.
//! The engine lock stays held across both, so ops record in apply order.
//!
//! - A create, or an alter that changes the schema, registers the schema in
//!   the sync schema registry. Later ops carry its HLC.
//! - A put, delete or erase appends one op to the op log and the pending
//!   queue.
//! - A drop records nothing, because the sync protocol carries no drop op.
//!   The schema doc stays, so a re-create continues its history and its
//!   newer schema wins the merge.
//!
//! The inbound sync path writes the engine directly, so a received op is
//! never sent back. A writer with no outbound records nothing, and a wasm
//! build carries no sync.
//!
//! A record that fails after its engine write keeps the write. The error
//! reaches the caller, and the op never reaches peers.

use std::sync::Arc;

use nodedb_array::schema::ArraySchema;
use nodedb_array::types::coord::value::CoordValue;

use crate::engine::array::alter::ArrayAlter;
use crate::engine::array::engine::{ArrayEngineState, CellWrite};
use crate::engine::fts::critical::CriticalCommits;
use crate::error::LiteError;
use crate::storage::engine::StorageEngine;

/// The engine and the sync outbound one local array write goes through.
pub(crate) struct LocalArrayWriter<'a, S: StorageEngine> {
    pub(crate) state: &'a tokio::sync::Mutex<ArrayEngineState>,
    pub(crate) storage: &'a Arc<S>,
    /// The write admission. A read-only database refuses every write here.
    pub(crate) commits: &'a CriticalCommits,
    /// The sync emitter. `None` records nothing.
    #[cfg(not(target_arch = "wasm32"))]
    pub(crate) outbound: Option<&'a crate::sync::array::ArrayOutbound<S>>,
}

impl<S: StorageEngine> LocalArrayWriter<'_, S> {
    /// Create array `name` and register its schema.
    pub(crate) async fn create_array(
        &self,
        name: &str,
        schema: ArraySchema,
        audit_retain_ms: Option<i64>,
        minimum_audit_retain_ms: Option<u64>,
    ) -> Result<(), LiteError> {
        self.commits.check_writable("create_array")?;
        let mut state = self.state.lock().await;
        let bumped_internally = state.snapshots_ref().is_some();
        #[cfg(not(target_arch = "wasm32"))]
        let record = self.outbound.map(|outbound| (outbound, schema.clone()));
        state
            .create_array(
                self.storage,
                name,
                schema,
                audit_retain_ms,
                minimum_audit_retain_ms,
            )
            .await?;
        #[cfg(not(target_arch = "wasm32"))]
        if let Some((outbound, schema)) = record {
            outbound
                .register_schema(name, &schema)
                .await
                .map_err(|e| unrecorded(name, "create", e))?;
        }
        if !bumped_internally {
            self.commits.snapshots.bump_structural(name);
        }
        Ok(())
    }

    /// Apply `alter` to array `name`. A schema change registers the new
    /// schema. A retention change leaves the schema, so it registers nothing.
    pub(crate) async fn alter_array(&self, name: &str, alter: ArrayAlter) -> Result<(), LiteError> {
        self.commits.check_writable("alter_array")?;
        let mut state = self.state.lock().await;
        let bumped_internally = state.snapshots_ref().is_some();
        #[cfg(not(target_arch = "wasm32"))]
        let record = self
            .outbound
            .and_then(|outbound| alter.schema.clone().map(|schema| (outbound, schema)));
        state.alter_array(self.storage, name, alter).await?;
        #[cfg(not(target_arch = "wasm32"))]
        if let Some((outbound, schema)) = record {
            outbound
                .register_schema(name, &schema)
                .await
                .map_err(|e| unrecorded(name, "alter", e))?;
        }
        if !bumped_internally {
            self.commits.snapshots.bump_structural(name);
        }
        Ok(())
    }

    /// Drop array `name` and every cell it holds.
    pub(crate) async fn drop_array(&self, name: &str) -> Result<(), LiteError> {
        self.commits.check_writable("drop_array")?;
        let bumped_internally = {
            let mut state = self.state.lock().await;
            let has = state.snapshots_ref().is_some();
            state.delete_array(self.storage, name).await?;
            has
        };
        if !bumped_internally {
            self.commits.snapshots.bump_structural(name);
        }
        Ok(())
    }

    /// Write `cells` into array `name` in order. Returns the cells written.
    ///
    /// A refused cell stops the write. The cells before it stay written and
    /// recorded.
    pub(crate) async fn put_cells(
        &self,
        name: &str,
        cells: Vec<CellWrite>,
    ) -> Result<u64, LiteError> {
        self.commits.check_writable("array_put_cell")?;
        let mut state = self.state.lock().await;
        let mut written = 0u64;
        for cell in cells {
            let (valid_from_ms, valid_until_ms) = (cell.valid_from_ms, cell.valid_until_ms);
            #[cfg(not(target_arch = "wasm32"))]
            let record = self
                .outbound
                .map(|outbound| (outbound, cell.coord.clone(), cell.attrs.clone()));
            state.put_cell(self.storage, name, cell).await?;
            #[cfg(not(target_arch = "wasm32"))]
            if let Some((outbound, coord, attrs)) = record {
                outbound
                    .emit_put(name, coord, attrs, valid_from_ms, valid_until_ms)
                    .await
                    .map_err(|e| unrecorded(name, "put", e))?;
            }
            #[cfg(target_arch = "wasm32")]
            let _ = (valid_from_ms, valid_until_ms);
            written += 1;
        }
        Ok(written)
    }

    /// Tombstone each of `coords` in array `name` at `system_from_ms`.
    /// Returns the cells deleted.
    pub(crate) async fn delete_cells(
        &self,
        name: &str,
        coords: Vec<Vec<CoordValue>>,
        system_from_ms: i64,
    ) -> Result<u64, LiteError> {
        self.commits.check_writable("array_delete_cell")?;
        let mut state = self.state.lock().await;
        let mut deleted = 0u64;
        for coord in coords {
            #[cfg(not(target_arch = "wasm32"))]
            let record = self.outbound.map(|outbound| (outbound, coord.clone()));
            state.delete_cell(name, coord, system_from_ms)?;
            #[cfg(not(target_arch = "wasm32"))]
            if let Some((outbound, coord)) = record {
                outbound
                    .emit_delete(name, coord, 0, nodedb_types::OPEN_UPPER)
                    .await
                    .map_err(|e| unrecorded(name, "delete", e))?;
            }
            deleted += 1;
        }
        Ok(deleted)
    }

    /// GDPR-erase `coord` in array `name` at `system_from_ms`. The erasure
    /// reaches disk before it is recorded.
    pub(crate) async fn erase_cell(
        &self,
        name: &str,
        coord: Vec<CoordValue>,
        system_from_ms: i64,
    ) -> Result<(), LiteError> {
        self.commits.check_writable("array_gdpr_erase_cell")?;
        let mut state = self.state.lock().await;
        #[cfg(not(target_arch = "wasm32"))]
        let record = self.outbound.map(|outbound| (outbound, coord.clone()));
        state
            .gdpr_erase_cell(self.storage, name, coord, system_from_ms)
            .await?;
        #[cfg(not(target_arch = "wasm32"))]
        if let Some((outbound, coord)) = record {
            outbound
                .emit_erase(name, coord, 0, nodedb_types::OPEN_UPPER)
                .await
                .map_err(|e| unrecorded(name, "erase", e))?;
        }
        Ok(())
    }
}

/// Log a write the engine kept but sync did not record, and return `e`.
#[cfg(not(target_arch = "wasm32"))]
fn unrecorded(array: &str, write: &str, e: LiteError) -> LiteError {
    tracing::error!(
        array,
        write,
        "array {write} applied locally but not recorded for sync; peers miss it: {e}"
    );
    e
}

#[cfg(all(test, not(target_arch = "wasm32")))]
mod tests {
    use std::sync::Arc;

    use nodedb_array::sync::hlc::Hlc;
    use nodedb_array::sync::op::ArrayOpKind;
    use nodedb_array::sync::op_log::OpLog;
    use nodedb_client::NodeDb;

    use crate::nodedb::NodeDbLite;
    use crate::storage::pagedb_storage::PagedbStorageMem;

    async fn open_db() -> Arc<NodeDbLite<PagedbStorageMem>> {
        let storage = PagedbStorageMem::open_in_memory().await.expect("storage");
        let db = NodeDbLite::open(storage).await.expect("open");
        db.execute_sql(
            "CREATE ARRAY grid DIMS (x INT64 [0..15]) ATTRS (v INT64) TILE_EXTENTS (4)",
            &[],
        )
        .await
        .expect("create");
        db
    }

    // The op log scan bridges into async storage with `block_in_place`.
    #[tokio::test(flavor = "multi_thread")]
    async fn sql_array_writes_reach_the_sync_op_log() {
        let db = open_db().await;
        assert!(
            db.array_schemas.schema_hlc("grid").is_some(),
            "a SQL CREATE ARRAY registers the schema"
        );
        db.execute_sql("INSERT INTO ARRAY grid COORDS (3) VALUES (7)", &[])
            .await
            .expect("insert");
        db.execute_sql("DELETE FROM ARRAY grid WHERE COORDS IN ((3))", &[])
            .await
            .expect("delete");

        let ops: Vec<_> = db
            .array_outbound
            .op_log()
            .scan_from(Hlc::ZERO)
            .expect("scan")
            .map(|op| op.expect("op"))
            .collect();
        let kinds: Vec<ArrayOpKind> = ops.iter().map(|op| op.kind).collect();
        assert_eq!(kinds, vec![ArrayOpKind::Put, ArrayOpKind::Delete]);
        assert!(ops.iter().all(|op| op.header.array == "grid"));
        assert_eq!(
            db.array_outbound.pending().len().await.expect("pending"),
            2,
            "both ops wait for the sync push"
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_sql_alter_reaches_the_schema_registry() {
        let db = open_db().await;
        let before = db.array_schemas.schema_hlc("grid").expect("registered");
        db.execute_sql("ALTER ARRAY grid ALTER ATTR v SET (SCALE 0.5)", &[])
            .await
            .expect("alter");
        let after = db.array_schemas.schema_hlc("grid").expect("registered");
        assert!(after > before, "the altered schema mints a newer HLC");
        let schema = db
            .array_schemas
            .schema("grid")
            .expect("read")
            .expect("registered");
        assert_eq!(schema.attrs[0].meta.scale, Some(0.5));
    }
}
