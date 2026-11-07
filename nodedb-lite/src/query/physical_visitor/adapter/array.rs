// SPDX-License-Identifier: Apache-2.0
//! ArrayOp dispatch for the Lite physical visitor.

use std::sync::Arc;

use nodedb_array::query::region::{ArrayRegion, PolygonZone};
use nodedb_array::query::slice::Slice;
use nodedb_array::types::cell_value::value::CellValue;
use nodedb_array::types::coord::value::CoordValue;
use nodedb_physical::physical_plan::ArrayOp;
use nodedb_types::ShardBucket;
use nodedb_types::result::QueryResult;

use crate::engine::array::engine::CellWrite;
use crate::engine::array::ops::aggregate::AggregateRequest;
use crate::engine::array::ops::elementwise::ElementwiseRequest;
use crate::engine::array::ops::slice::SliceRequest;
use crate::engine::array::read::ReadAt;
use crate::error::LiteError;
use crate::query::engine::LiteQueryEngine;
use crate::runtime::now_millis_i64;
use crate::storage::engine::StorageEngine;

use super::{LitePhysicalFut, execute_surrogate_scan_at};

/// Refuse a shard bucket. A bucket splits one array read across cluster
/// shards, and NodeDB-Lite hosts one shard.
fn refuse_shard_bucket(op: &str, bucket: Option<&ShardBucket>) -> Result<(), LiteError> {
    match bucket {
        None => Ok(()),
        Some(_) => Err(LiteError::Unsupported {
            detail: format!(
                "{op}: a shard bucket splits a read across cluster shards, and NodeDB-Lite \
                 hosts one shard"
            ),
        }),
    }
}

/// Decode the msgpack `what` of `op`.
fn decode<T: zerompk::FromMessagePackOwned>(
    op: &str,
    what: &str,
    bytes: &[u8],
) -> Result<T, LiteError> {
    zerompk::from_msgpack(bytes).map_err(|e| LiteError::Serialization {
        detail: format!("{op}: decode {what}: {e}"),
    })
}

/// [`decode`], with empty bytes meaning `None`.
fn decode_optional<T: zerompk::FromMessagePackOwned>(
    op: &str,
    what: &str,
    bytes: &[u8],
) -> Result<Option<T>, LiteError> {
    if bytes.is_empty() {
        return Ok(None);
    }
    decode(op, what, bytes).map(Some)
}

/// Local mirror of `nodedb::engine::array::wal::ArrayPutCell` for
/// deserializing `ArrayOp::Put.cells_msgpack` without a dependency on the
/// Origin binary crate. Field order and types must match the Origin
/// definition exactly because zerompk encodes structs as positional arrays.
#[derive(serde::Deserialize, zerompk::FromMessagePack)]
struct PutCellWire {
    coord: Vec<CoordValue>,
    attrs: Vec<CellValue>,
    // Ignored: `ArrayEngineState::put_cell` binds the surrogate.
    _surrogate: nodedb_types::Surrogate,
    system_from_ms: i64,
    valid_from_ms: i64,
    valid_until_ms: i64,
}

pub(super) fn dispatch<'a, S: StorageEngine + 'a>(
    engine: &'a LiteQueryEngine<S>,
    op: &ArrayOp,
) -> Result<LitePhysicalFut<'a>, LiteError> {
    match op {
        ArrayOp::OpenArray {
            array_id,
            schema_msgpack,
            audit_retain_ms,
            minimum_audit_retain_ms,
            ..
        } => {
            let name = array_id.name.clone();
            let schema_bytes = schema_msgpack.clone();
            let audit_retain_ms = *audit_retain_ms;
            let minimum_audit_retain_ms = *minimum_audit_retain_ms;
            let array_state = Arc::clone(&engine.array_state);
            let storage = Arc::clone(&engine.storage);
            Ok(Box::pin(async move {
                let schema =
                    zerompk::from_msgpack(&schema_bytes).map_err(|e| LiteError::Serialization {
                        detail: format!("decode ArraySchema: {e}"),
                    })?;
                let mut state = array_state.lock().await;
                state
                    .create_array(
                        &storage,
                        &name,
                        schema,
                        audit_retain_ms,
                        minimum_audit_retain_ms,
                    )
                    .await?;
                Ok(QueryResult {
                    columns: vec![],
                    rows: vec![],
                    rows_affected: 1,
                    command: None,
                })
            }))
        }

        ArrayOp::Put {
            array_id,
            cells_msgpack,
            ..
        } => {
            let name = array_id.name.clone();
            let cells_bytes = cells_msgpack.clone();
            let array_state = Arc::clone(&engine.array_state);
            let storage = Arc::clone(&engine.storage);
            Ok(Box::pin(async move {
                let cells: Vec<PutCellWire> =
                    zerompk::from_msgpack(&cells_bytes).map_err(|e| LiteError::Serialization {
                        detail: format!("decode Put cells: {e}"),
                    })?;
                let mut state = array_state.lock().await;
                let mut rows_affected: u64 = 0;
                for cell in cells {
                    state
                        .put_cell(
                            &storage,
                            &name,
                            CellWrite {
                                coord: cell.coord,
                                attrs: cell.attrs,
                                system_from_ms: cell.system_from_ms,
                                valid_from_ms: cell.valid_from_ms,
                                valid_until_ms: cell.valid_until_ms,
                            },
                        )
                        .await?;
                    rows_affected += 1;
                }
                Ok(QueryResult {
                    columns: vec![],
                    rows: vec![],
                    rows_affected,
                    command: Some("INSERT".into()),
                })
            }))
        }

        ArrayOp::Delete {
            array_id,
            coords_msgpack,
            ..
        } => {
            let name = array_id.name.clone();
            let coords_bytes = coords_msgpack.clone();
            let array_state = Arc::clone(&engine.array_state);
            Ok(Box::pin(async move {
                let coords: Vec<Vec<CoordValue>> =
                    zerompk::from_msgpack(&coords_bytes).map_err(|e| LiteError::Serialization {
                        detail: format!("decode Delete coords: {e}"),
                    })?;
                let now = now_millis_i64();
                let mut state = array_state.lock().await;
                let mut rows_affected: u64 = 0;
                for coord in coords {
                    state.delete_cell(&name, coord, now)?;
                    rows_affected += 1;
                }
                Ok(QueryResult {
                    columns: vec![],
                    rows: vec![],
                    rows_affected,
                    command: Some("DELETE".into()),
                })
            }))
        }

        ArrayOp::Slice {
            array_id,
            slice_msgpack,
            attr_projection,
            limit,
            cell_filter,
            shard_bucket,
            system_time,
            valid_at_ms,
            zone_msgpack,
            physical,
        } => {
            const OP: &str = "ARRAY_SLICE";
            refuse_shard_bucket(OP, shard_bucket.as_ref())?;
            let slice: Slice = decode(OP, "slice predicate", slice_msgpack)?;
            let zone: Option<PolygonZone> = decode_optional(OP, "zone", zone_msgpack)?;
            let req = SliceRequest {
                name: array_id.name.clone(),
                region: ArrayRegion::new(slice, zone),
                attr_projection: attr_projection.clone(),
                limit: *limit,
                cell_filter: cell_filter.clone(),
                at: ReadAt::from_scope(OP, system_time, *valid_at_ms)?,
                physical: *physical,
            };
            let array_state = Arc::clone(&engine.array_state);
            let storage = Arc::clone(&engine.storage);
            Ok(Box::pin(async move {
                crate::engine::array::ops::slice::slice(&array_state, &storage, req).await
            }))
        }

        ArrayOp::Flush { array_id, .. } => {
            let name = array_id.name.clone();
            let array_state = Arc::clone(&engine.array_state);
            let storage = Arc::clone(&engine.storage);
            Ok(Box::pin(async move {
                let mut state = array_state.lock().await;
                state.flush(&storage, &name).await?;
                Ok(QueryResult {
                    columns: vec![],
                    rows: vec![],
                    rows_affected: 0,
                    command: None,
                })
            }))
        }

        ArrayOp::DropArray { array_id } => {
            let name = array_id.name.clone();
            let array_state = Arc::clone(&engine.array_state);
            let storage = Arc::clone(&engine.storage);
            Ok(Box::pin(async move {
                let mut state = array_state.lock().await;
                state.delete_array(&storage, &name).await?;
                Ok(QueryResult {
                    columns: vec![],
                    rows: vec![],
                    rows_affected: 1,
                    command: None,
                })
            }))
        }

        // Origin stages `DROP ARRAY` reversibly and compensates across cores
        // with `PurgeArrayDrop`. Lite's `DropArray` deletes the manifest and
        // catalog entry outright, so no tombstone exists to purge. Answering
        // `Ok` would report a compensation that did not happen.
        ArrayOp::PurgeArrayDrop { array_id } => Err(LiteError::BadRequest {
            detail: format!(
                "purge of a staged array drop is not supported in NodeDB-Lite \
                 (array '{}'): a Lite drop leaves no tombstone to purge",
                array_id.name
            ),
        }),

        ArrayOp::RekeyArray { array_id, .. } => Err(LiteError::Unsupported {
            detail: format!(
                "RekeyArray (MOVE TENANT) is unsupported on the single-node Lite engine (array '{}')",
                array_id.name
            ),
        }),

        ArrayOp::Aggregate {
            array_id,
            attr_idx,
            reducer,
            group_by_dim,
            cell_filter,
            return_partial,
            shard_bucket,
            system_time,
            valid_at_ms,
            region_msgpack,
            physical,
        } => {
            const OP: &str = "ARRAY_AGG";
            refuse_shard_bucket(OP, shard_bucket.as_ref())?;
            if *return_partial {
                return Err(LiteError::Unsupported {
                    detail: format!(
                        "{OP}: a partial aggregate merges across shards, and NodeDB-Lite \
                         hosts one shard; read the final value"
                    ),
                });
            }
            let req = AggregateRequest {
                name: array_id.name.clone(),
                attr_idx: *attr_idx,
                reducer: *reducer,
                group_by_dim: *group_by_dim,
                region: decode_optional(OP, "region", region_msgpack)?,
                cell_filter: cell_filter.clone(),
                at: ReadAt::from_scope(OP, system_time, *valid_at_ms)?,
                physical: *physical,
            };
            let array_state = Arc::clone(&engine.array_state);
            let storage = Arc::clone(&engine.storage);
            Ok(Box::pin(async move {
                crate::engine::array::ops::aggregate::aggregate(&array_state, &storage, req).await
            }))
        }

        ArrayOp::Elementwise {
            left,
            right,
            op,
            attr_idx,
            cell_filter,
            shard_bucket,
            system_time,
            valid_at_ms,
        } => {
            const OP: &str = "ARRAY_ELEMENTWISE";
            refuse_shard_bucket(OP, shard_bucket.as_ref())?;
            let req = ElementwiseRequest {
                left: left.name.clone(),
                right: right.name.clone(),
                op: *op,
                attr_idx: *attr_idx,
                cell_filter: cell_filter.clone(),
                at: ReadAt::from_scope(OP, system_time, *valid_at_ms)?,
            };
            let array_state = Arc::clone(&engine.array_state);
            let storage = Arc::clone(&engine.storage);
            Ok(Box::pin(async move {
                crate::engine::array::ops::elementwise::elementwise_op(&array_state, &storage, req)
                    .await
            }))
        }

        ArrayOp::Compact {
            array_id,
            audit_retain_ms,
        } => {
            let name = array_id.name.clone();
            let retain_ms = *audit_retain_ms;
            let array_state = Arc::clone(&engine.array_state);
            let storage = Arc::clone(&engine.storage);
            Ok(Box::pin(async move {
                crate::engine::array::ops::compact::compact(
                    &array_state,
                    &storage,
                    &name,
                    retain_ms,
                )
                .await
            }))
        }

        ArrayOp::SurrogateBitmapScan {
            array_id,
            slice_msgpack,
            system_time,
        } => {
            let name = array_id.name.clone();
            let slice_bytes = slice_msgpack.clone();
            let system_as_of = ReadAt::from_scope("array surrogate scan", system_time, None)?
                .system_as_of;
            let array_state = Arc::clone(&engine.array_state);
            let storage = Arc::clone(&engine.storage);
            Ok(Box::pin(async move {
                let bitmap = execute_surrogate_scan_at(
                    &array_state,
                    &storage,
                    &name,
                    &slice_bytes,
                    system_as_of,
                )
                .await?;
                let mut bitmap_bytes = Vec::new();
                bitmap
                    .serialize_into(&mut bitmap_bytes)
                    .map_err(|e| LiteError::Serialization {
                        detail: format!("serialize surrogate bitmap: {e}"),
                    })?;
                Ok(QueryResult {
                    columns: vec!["bitmap".to_string()],
                    rows: vec![vec![nodedb_types::value::Value::Bytes(bitmap_bytes)]],
                    rows_affected: 0,
                    command: None,
                })
            }))
        }
    }
}
