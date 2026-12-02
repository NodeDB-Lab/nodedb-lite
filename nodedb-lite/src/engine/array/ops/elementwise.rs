// SPDX-License-Identifier: Apache-2.0

//! `ArrayOp::Elementwise` handler for NodeDB-Lite.
//!
//! Resolves each array's live cells at the read point into one tile, then
//! applies the op to the named attr of every aligned cell pair. A cell
//! present on one side only pairs with NULL. Each row holds the cell's
//! coordinates by dim name, then the op result under the attr's name. A
//! temporal read ends with one `truncated_before_horizon` summary row. The
//! flag is set when either array's cutoff predates its tile versions.

use std::sync::Arc;

use nodedb_array::query::elementwise::{BinaryOp, elementwise};
use nodedb_array::query::region::ArrayRegion;
use nodedb_array::tile::sparse_tile::{RowKind, SparseTile};
use nodedb_physical::physical_plan::ArrayBinaryOp;
use nodedb_types::SurrogateBitmap;
use nodedb_types::result::QueryResult;
use nodedb_types::value::Value;

use crate::engine::array::engine::ArrayEngineState;
use crate::engine::array::errors::array_error;
use crate::engine::array::ops::util::cell::{cell_value_to_value, coord_value_to_value};
use crate::engine::array::ops::util::horizon::push_horizon_summary;
use crate::engine::array::ops::util::resolved::{filter_cells, resolved_tile};
use crate::engine::array::published::array_state_for_read;
use crate::engine::array::read::ReadAt;
use crate::error::LiteError;
use crate::storage::engine::StorageEngine;

/// One `ArrayOp::Elementwise` read.
pub struct ElementwiseRequest {
    pub left: String,
    pub right: String,
    pub op: ArrayBinaryOp,
    pub attr_idx: u32,
    pub cell_filter: Option<SurrogateBitmap>,
    pub at: ReadAt,
}

fn map_binary_op(op: ArrayBinaryOp) -> BinaryOp {
    match op {
        ArrayBinaryOp::Add => BinaryOp::Add,
        ArrayBinaryOp::Sub => BinaryOp::Sub,
        ArrayBinaryOp::Mul => BinaryOp::Mul,
        ArrayBinaryOp::Div => BinaryOp::Div,
    }
}

/// Execute `ArrayOp::Elementwise` for the Lite engine.
pub async fn elementwise_op<S: StorageEngine>(
    array_state: &Arc<tokio::sync::Mutex<ArrayEngineState>>,
    storage: &Arc<S>,
    req: ElementwiseRequest,
) -> Result<QueryResult, LiteError> {
    let ElementwiseRequest {
        left,
        right,
        op,
        attr_idx,
        cell_filter,
        at,
    } = req;
    let whole = ArrayRegion::default();
    let lstate = array_state_for_read(array_state, &left)
        .await?
        .ok_or_else(|| LiteError::BadRequest {
            detail: format!("array '{left}' not found"),
        })?;
    let rstate = array_state_for_read(array_state, &right)
        .await?
        .ok_or_else(|| LiteError::BadRequest {
            detail: format!("array '{right}' not found"),
        })?;
    if lstate.schema_hash != rstate.schema_hash {
        return Err(LiteError::BadRequest {
            detail: format!(
                "ARRAY_ELEMENTWISE: arrays '{left}' and '{right}' have different schemas; \
                 both need the same dims, attrs, tile extents and orders"
            ),
        });
    }
    let schema = lstate.schema.clone();
    let left_read = lstate.resolve_cells(storage, &left, &whole, at).await?;
    let right_read = rstate.resolve_cells(storage, &right, &whole, at).await?;
    let truncated_before_horizon =
        left_read.truncated_before_horizon || right_read.truncated_before_horizon;
    let (left_cells, right_cells) = (left_read.cells, right_read.cells);
    let attr = attr_idx as usize;
    let attr_name = schema
        .attrs
        .get(attr)
        .map(|a| a.name.clone())
        .ok_or_else(|| LiteError::BadRequest {
            detail: format!(
                "ARRAY_ELEMENTWISE: attr index {attr_idx} is out of range for the {} attrs \
                 of '{left}'",
                schema.attrs.len()
            ),
        })?;

    let l = resolved_tile(&schema, &filter_cells(left_cells, cell_filter.as_ref()))?;
    let r = resolved_tile(&schema, &filter_cells(right_cells, cell_filter.as_ref()))?;
    let context = format!("ARRAY_ELEMENTWISE on '{left}' and '{right}'");
    let out = elementwise(&schema, &l, &r, map_binary_op(op), attr)
        .map_err(|e| array_error(&context, e))?;

    let mut columns: Vec<String> = schema.dims.iter().map(|d| d.name.clone()).collect();
    columns.push(attr_name);
    let mut rows = result_rows(&left, &out, attr)?;
    if at.temporal {
        push_horizon_summary(&mut columns, &mut rows, truncated_before_horizon);
    }
    Ok(QueryResult {
        columns,
        rows,
        rows_affected: 0,
        command: None,
    })
}

/// One row per live row of `out`: its coordinates, then attr `attr`.
fn result_rows(array: &str, out: &SparseTile, attr: usize) -> Result<Vec<Vec<Value>>, LiteError> {
    let corrupt = |detail: String| LiteError::Storage {
        detail: format!("ARRAY_ELEMENTWISE on '{array}': {detail}"),
    };
    let col = out
        .attr_cols
        .get(attr)
        .ok_or_else(|| corrupt(format!("the result has no attr column {attr}")))?;
    let mut rows = Vec::with_capacity(col.len());
    let mut live = 0usize;
    for row in 0..out.row_count() {
        let kind = out
            .row_kind(row)
            .map_err(|e| corrupt(format!("row {row}: {e}")))?;
        if kind != RowKind::Live {
            continue;
        }
        let mut cells = Vec::with_capacity(out.dim_dicts.len() + 1);
        for dict in &out.dim_dicts {
            let coord = dict
                .indices
                .get(row)
                .and_then(|&i| dict.values.get(i as usize))
                .ok_or_else(|| corrupt(format!("row {row} has no coordinate")))?;
            cells.push(coord_value_to_value(array, coord)?);
        }
        let value = col
            .get(live)
            .ok_or_else(|| corrupt(format!("live row {live} has no value")))?;
        cells.push(cell_value_to_value(value.clone()));
        rows.push(cells);
        live += 1;
    }
    Ok(rows)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::array::ops::util::fixture::{at, open, put};
    use crate::engine::array::ops::util::horizon::HORIZON_COLUMN;

    fn add(at: ReadAt) -> ElementwiseRequest {
        ElementwiseRequest {
            left: "l".into(),
            right: "r".into(),
            op: ArrayBinaryOp::Add,
            attr_idx: 0,
            cell_filter: None,
            at,
        }
    }

    /// A temporal read ends with the horizon row, set only below the
    /// oldest version. A live read carries no horizon column.
    #[tokio::test]
    async fn a_temporal_elementwise_reports_the_horizon() {
        let (state, storage) = open(&["l", "r"]).await;
        put(&state, &storage, "l", 1, 1, 1_000).await;
        put(&state, &storage, "r", 1, 10, 1_000).await;

        let below = elementwise_op(&state, &storage, add(at(Some(500))))
            .await
            .unwrap();
        assert_eq!(below.columns, vec!["x", "v", HORIZON_COLUMN]);
        assert_eq!(
            below.rows,
            vec![vec![Value::Null, Value::Null, Value::Bool(true)]]
        );

        let above = elementwise_op(&state, &storage, add(at(Some(2_000))))
            .await
            .unwrap();
        assert_eq!(above.rows.len(), 2);
        assert_eq!(above.rows[0][2], Value::Null);
        assert_eq!(
            above.rows[1],
            vec![Value::Null, Value::Null, Value::Bool(false)]
        );

        let live = elementwise_op(&state, &storage, add(at(None)))
            .await
            .unwrap();
        assert_eq!(live.columns, vec!["x", "v"]);
        assert_eq!(live.rows.len(), 1);
    }
}
