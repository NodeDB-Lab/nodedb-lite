// SPDX-License-Identifier: Apache-2.0
//! `ON CONFLICT DO UPDATE` merging against stored rows.

use nodedb_crs::CrsContext;
use nodedb_types::value::Value;

use crate::error::LiteError;
use crate::query::assignments::{coerce_to_columns, resolve_updates_with_excluded};

use super::super::reads::row_to_object;

type UpdateValue = nodedb_physical::physical_plan::document::types::UpdateValue;

/// Apply `ON CONFLICT DO UPDATE` assignments to an existing row.
///
/// Each assignment evaluates against the existing row, with `EXCLUDED.col`
/// bound to `incoming`, the row the INSERT proposed.
pub(super) fn apply_conflict_updates(
    mut existing: Vec<Value>,
    incoming: &Value,
    updates: &[(String, UpdateValue)],
    columns: &[nodedb_types::columnar::ColumnDef],
    crs: &CrsContext<'_>,
) -> Result<Vec<Value>, LiteError> {
    let col_names: Vec<_> = columns.iter().map(|column| column.name.clone()).collect();
    let current = row_to_object(&col_names, &existing);
    let resolved = resolve_updates_with_excluded(updates, &current, incoming, crs)?;
    let mut resolved = coerce_to_columns(resolved, columns)?;
    for (column, slot) in columns.iter().zip(&mut existing) {
        if let Some(value) = resolved.remove(&column.name) {
            *slot = value;
        }
    }
    Ok(existing)
}
