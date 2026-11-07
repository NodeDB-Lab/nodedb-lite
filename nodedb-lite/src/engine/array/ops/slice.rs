// SPDX-License-Identifier: Apache-2.0

//! `ArrayOp::Slice` handler for NodeDB-Lite.
//!
//! Resolves every live cell inside the region at the read point, then
//! emits one row per cell: its coordinates by dim name, then the projected
//! attrs by attr name, as Origin names them.

use std::sync::Arc;

use nodedb_array::query::physical::physical_cells;
use nodedb_array::query::region::ArrayRegion;
use nodedb_types::SurrogateBitmap;
use nodedb_types::result::QueryResult;
use nodedb_types::value::Value;

use crate::engine::array::engine::ArrayEngineState;
use crate::engine::array::ops::util::cell::{cell_value_to_value, coord_value_to_value};
use crate::engine::array::ops::util::resolved::filter_cells;
use crate::engine::array::read::ReadAt;
use crate::error::LiteError;
use crate::storage::engine::StorageEngine;

/// One `ArrayOp::Slice` read.
pub struct SliceRequest {
    pub name: String,
    /// The coordinate box and the optional polygon zone inside it.
    pub region: ArrayRegion,
    /// Attr indices to emit, in order. Empty emits every attr.
    pub attr_projection: Vec<u32>,
    /// `0` emits every cell.
    pub limit: u32,
    pub cell_filter: Option<SurrogateBitmap>,
    pub at: ReadAt,
    /// Read attrs through their nodata, scale and offset.
    pub physical: bool,
}

/// Execute `ArrayOp::Slice` for the Lite engine.
pub async fn slice<S: StorageEngine>(
    array_state: &Arc<tokio::sync::Mutex<ArrayEngineState>>,
    storage: &Arc<S>,
    req: SliceRequest,
) -> Result<QueryResult, LiteError> {
    let SliceRequest {
        name,
        region,
        attr_projection,
        limit,
        cell_filter,
        at,
        physical,
    } = req;
    let (schema, cells) = {
        let state = array_state.lock().await;
        let schema = state
            .arrays
            .get(&name)
            .map(|a| a.schema.clone())
            .ok_or_else(|| LiteError::BadRequest {
                detail: format!("array '{name}' not found"),
            })?;
        let cells = state.resolve_cells(storage, &name, &region, at).await?;
        (schema, cells)
    };

    let projection: Vec<usize> = if attr_projection.is_empty() {
        (0..schema.attrs.len()).collect()
    } else {
        attr_projection.iter().map(|&i| i as usize).collect()
    };
    let mut columns: Vec<String> = schema.dims.iter().map(|d| d.name.clone()).collect();
    for &i in &projection {
        let attr = schema.attrs.get(i).ok_or_else(|| LiteError::BadRequest {
            detail: format!(
                "ARRAY_SLICE: attr index {i} is out of range for the {} attrs of '{name}'",
                schema.attrs.len()
            ),
        })?;
        columns.push(attr.name.clone());
    }

    let cap = limit as usize;
    let mut rows: Vec<Vec<Value>> = Vec::new();
    for cell in filter_cells(cells, cell_filter.as_ref()) {
        let mut row = Vec::with_capacity(columns.len());
        for c in &cell.coord {
            row.push(coord_value_to_value(&name, c)?);
        }
        let attrs = if physical {
            physical_cells(&schema, cell.payload.attrs)
        } else {
            cell.payload.attrs
        };
        for &i in &projection {
            row.push(attrs.get(i).cloned().map_or(Value::Null, cell_value_to_value));
        }
        rows.push(row);
        if cap > 0 && rows.len() >= cap {
            break;
        }
    }

    Ok(QueryResult {
        columns,
        rows,
        rows_affected: 0,
        command: None,
    })
}
