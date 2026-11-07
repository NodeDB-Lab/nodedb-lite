// SPDX-License-Identifier: Apache-2.0

//! `ArrayOp::Aggregate` handler for NodeDB-Lite.
//!
//! Resolves every live cell inside the region at the read point, folds the
//! cells as one tile, and finalizes once. Each coordinate contributes its
//! one visible version, so an overwritten cell counts once.
//!
//! Rows, as Origin names them:
//! - A scalar reducer: `result`, after `group` when grouped.
//! - A histogram: one row per bin with `bin_lo`, `bin_hi` and `count`,
//!   zero-count bins included, after `group` when grouped.
//! - A temporal read: one trailing `truncated_before_horizon` summary row.

use std::sync::Arc;

use nodedb_array::query::agg_number::AggScalar;
use nodedb_array::query::aggregate::{
    AggOutput, AggRead, AggregateResult, Reducer, aggregate_attr, group_by_dim,
};
use nodedb_array::query::region::ArrayRegion;
use nodedb_physical::physical_plan::ArrayReducer;
use nodedb_types::SurrogateBitmap;
use nodedb_types::result::QueryResult;
use nodedb_types::value::Value;

use crate::engine::array::engine::ArrayEngineState;
use crate::engine::array::errors::array_error;
use crate::engine::array::ops::util::cell::coord_value_to_value;
use crate::engine::array::ops::util::horizon::push_horizon_summary;
use crate::engine::array::ops::util::resolved::{filter_cells, resolved_tile};
use crate::engine::array::read::{ReadAt, ResolvedRead};
use crate::error::LiteError;
use crate::storage::engine::StorageEngine;

/// One `ArrayOp::Aggregate` read.
pub struct AggregateRequest {
    pub name: String,
    pub attr_idx: u32,
    pub reducer: ArrayReducer,
    /// The dim index to group by. Negative reduces every cell to one value.
    pub group_by_dim: i32,
    /// The coordinate box and polygon zone to reduce. `None` reads the whole array.
    pub region: Option<ArrayRegion>,
    pub cell_filter: Option<SurrogateBitmap>,
    pub at: ReadAt,
    /// Reduce physical values: nodata skipped, `raw * scale + offset`.
    pub physical: bool,
}

/// Execute `ArrayOp::Aggregate` for the Lite engine.
pub async fn aggregate<S: StorageEngine>(
    array_state: &Arc<tokio::sync::Mutex<ArrayEngineState>>,
    storage: &Arc<S>,
    req: AggregateRequest,
) -> Result<QueryResult, LiteError> {
    let AggregateRequest {
        name,
        attr_idx,
        reducer,
        group_by_dim: group_by_dim_idx,
        region,
        cell_filter,
        at,
        physical,
    } = req;
    let reducer = reducer.engine().map_err(|e| LiteError::BadRequest {
        detail: format!("ARRAY_AGG: {e}"),
    })?;
    let region = region.unwrap_or_default();

    let (schema, read) = {
        let state = array_state.lock().await;
        let schema = state
            .arrays
            .get(&name)
            .map(|a| a.schema.clone())
            .ok_or_else(|| LiteError::BadRequest {
                detail: format!("array '{name}' not found"),
            })?;
        let read = state.resolve_cells(storage, &name, &region, at).await?;
        (schema, read)
    };
    let ResolvedRead {
        cells,
        truncated_before_horizon,
    } = read;

    let attr = attr_idx as usize;
    let spec = schema
        .attrs
        .get(attr)
        .ok_or_else(|| LiteError::BadRequest {
            detail: format!(
                "ARRAY_AGG: attr index {attr_idx} is out of range for the {} attrs of '{name}'",
                schema.attrs.len()
            ),
        })?;
    let group_dim = usize::try_from(group_by_dim_idx).ok();
    if let Some(d) = group_dim
        && d >= schema.dims.len()
    {
        return Err(LiteError::BadRequest {
            detail: format!(
                "ARRAY_AGG: group dim index {d} is out of range for the {} dims of '{name}'",
                schema.dims.len()
            ),
        });
    }
    let read = AggRead {
        reducer,
        meta: &spec.meta,
        physical,
    };
    let tile = resolved_tile(&schema, &filter_cells(cells, cell_filter.as_ref()))?;
    let histogram = matches!(reducer, Reducer::Histogram(_));

    let mut rows: Vec<Vec<Value>> = Vec::new();
    let mut columns = match group_dim {
        None => {
            push_result_rows(&name, None, aggregate_attr(&tile, attr, &read), &mut rows)?;
            result_columns(false, histogram)
        }
        Some(dim) => {
            for group in group_by_dim(&tile, dim, attr, &read) {
                let key = coord_value_to_value(&name, &group.key)?;
                push_result_rows(&name, Some(key), group.result, &mut rows)?;
            }
            result_columns(true, histogram)
        }
    };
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

fn result_columns(grouped: bool, histogram: bool) -> Vec<String> {
    let mut columns = Vec::new();
    if grouped {
        columns.push("group".to_string());
    }
    if histogram {
        columns.extend(["bin_lo", "bin_hi", "count"].map(String::from));
    } else {
        columns.push("result".to_string());
    }
    columns
}

/// The rows of one finalized partial, `group` first when grouped.
fn push_result_rows(
    name: &str,
    group: Option<Value>,
    result: AggregateResult,
    rows: &mut Vec<Vec<Value>>,
) -> Result<(), LiteError> {
    let with_group = |cells: Vec<Value>| -> Vec<Value> {
        match &group {
            Some(g) => std::iter::once(g.clone()).chain(cells).collect(),
            None => cells,
        }
    };
    let context = format!("ARRAY_AGG on '{name}'");
    match result.finalize().map_err(|e| array_error(&context, e))? {
        AggOutput::Scalar(v) => {
            let cell = match v {
                Some(AggScalar::Int(i)) => Value::Integer(i),
                Some(AggScalar::Float(f)) => Value::Float(f),
                None => Value::Null,
            };
            rows.push(with_group(vec![cell]));
        }
        AggOutput::Bins(bins) => {
            for bin in bins {
                let count =
                    i64::try_from(bin.count).map_err(|_| LiteError::NumericValueOutOfRange {
                        detail: format!(
                            "{context}: bin count {} is out of range for bigint",
                            bin.count
                        ),
                    })?;
                rows.push(with_group(vec![
                    Value::Float(bin.lo),
                    Value::Float(bin.hi),
                    Value::Integer(count),
                ]));
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::array::ops::util::fixture::{at, open, put};
    use crate::engine::array::ops::util::horizon::HORIZON_COLUMN;

    fn count(at: ReadAt) -> AggregateRequest {
        AggregateRequest {
            name: "a".into(),
            attr_idx: 0,
            reducer: ArrayReducer::Count,
            group_by_dim: -1,
            region: None,
            cell_filter: None,
            at,
            physical: false,
        }
    }

    /// A temporal read ends with the horizon row, set only below the
    /// oldest version. A live read carries no horizon column.
    #[tokio::test]
    async fn a_temporal_aggregate_reports_the_horizon() {
        let (state, storage) = open(&["a"]).await;
        put(&state, &storage, "a", 1, 10, 1_000).await;

        let below = aggregate(&state, &storage, count(at(Some(500))))
            .await
            .unwrap();
        assert_eq!(below.columns, vec!["result", HORIZON_COLUMN]);
        assert_eq!(
            below.rows.last(),
            Some(&vec![Value::Null, Value::Bool(true)])
        );
        assert_eq!(below.rows.len(), 2, "one result row, then the summary row");
        assert_eq!(below.rows[0][1], Value::Null);

        let above = aggregate(&state, &storage, count(at(Some(2_000))))
            .await
            .unwrap();
        assert_eq!(
            above.rows.last(),
            Some(&vec![Value::Null, Value::Bool(false)])
        );
        assert_eq!(above.rows[0], vec![Value::Integer(1), Value::Null]);

        let live = aggregate(&state, &storage, count(at(None))).await.unwrap();
        assert_eq!(live.columns, vec!["result"]);
        assert_eq!(live.rows, vec![vec![Value::Integer(1)]]);
    }
}
