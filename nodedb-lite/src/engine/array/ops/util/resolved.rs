// SPDX-License-Identifier: Apache-2.0

//! Resolved cells as one sparse tile, and their surrogate filter.

use nodedb_array::schema::ArraySchema;
use nodedb_array::tile::sparse_tile::{SparseRow, SparseTile, SparseTileBuilder};
use nodedb_types::SurrogateBitmap;

use crate::engine::array::errors::array_error;
use crate::engine::array::read::ResolvedCell;
use crate::error::LiteError;

/// `cells` with every cell `filter` excludes removed. `None` keeps all.
pub fn filter_cells(
    cells: Vec<ResolvedCell>,
    filter: Option<&SurrogateBitmap>,
) -> Vec<ResolvedCell> {
    match filter {
        None => cells,
        Some(f) => cells
            .into_iter()
            .filter(|c| f.contains(c.payload.surrogate))
            .collect(),
    }
}

/// One sparse tile that holds every cell of `cells` as a live row, in order.
///
/// The cells hold one version per coordinate, so the tile is the array's
/// state at the point the cells were resolved at.
pub fn resolved_tile(
    schema: &ArraySchema,
    cells: &[ResolvedCell],
) -> Result<SparseTile, LiteError> {
    let mut builder = SparseTileBuilder::new(schema);
    for cell in cells {
        builder
            .push_row(SparseRow::live(
                &cell.coord,
                &cell.payload.attrs,
                cell.payload.surrogate,
                cell.payload.valid_from_ms,
                cell.payload.valid_until_ms,
            ))
            .map_err(|e| array_error(&format!("array '{}' resolved tile", schema.name), e))?;
    }
    Ok(builder.build())
}
