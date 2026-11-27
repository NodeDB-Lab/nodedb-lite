//! Row insertion with complete-key duplicate checks under the collection lock.

use std::collections::HashSet;

use nodedb_columnar::mutation::{BatchConflict, BatchRow};
use nodedb_types::Value;

use super::prepared::ColumnarRowEffect;
use super::segments::columnar_err_to_lite;
use super::state::CollectionState;
use crate::engine::fts::ordinal_admission::SystemStamp;
use crate::error::LiteError;

pub(super) fn insert_rows(
    state: &mut CollectionState,
    collection: &str,
    rows: Vec<Vec<Value>>,
    check_duplicates: bool,
    if_absent: bool,
    system_from: SystemStamp<'_>,
) -> Result<(Vec<Vec<Value>>, Vec<ColumnarRowEffect>), LiteError> {
    let requested_rows = rows.len();
    let mut keys = HashSet::with_capacity(requested_rows);
    let mut row_indices = Vec::with_capacity(requested_rows);
    let mut written = Vec::with_capacity(rows.len());
    for (index, row) in rows.into_iter().enumerate() {
        let key = state
            .mutation
            .encode_pk_from_row(&row)
            .map_err(columnar_err_to_lite)?;
        for (column, value) in state.mutation.schema().columns.iter().zip(&row) {
            if column.primary_key && matches!(value, Value::Null) {
                return Err(LiteError::NotNullViolation {
                    collection: collection.to_string(),
                    column: column.name.clone(),
                });
            }
        }
        if check_duplicates && (state.mutation.pk_index().contains(&key) || !keys.insert(key)) {
            if if_absent {
                continue;
            }
            return Err(LiteError::UniqueViolation {
                collection: collection.to_string(),
                detail: format!(
                    "primary key ({}) already exists",
                    state
                        .mutation
                        .schema()
                        .columns
                        .iter()
                        .zip(&row)
                        .filter(|(column, _)| column.primary_key)
                        .map(|(column, value)| format!("{}={value:?}", column.name))
                        .collect::<Vec<_>>()
                        .join(", "),
                ),
            });
        }
        written.push(row);
        row_indices.push(index);
    }
    let first = system_from.first_of(requested_rows);
    if requested_rows > 0 {
        super::upsert_batch::row_stamp(first, requested_rows - 1)?;
    }
    let stamps = row_indices
        .iter()
        .map(|&index| super::upsert_batch::row_stamp(first, index))
        .collect::<Result<Vec<_>, _>>()?;
    let before = state.mutation.memtable().row_count();
    for (row, &stamp) in written.iter_mut().zip(&stamps) {
        super::reserved_cells::stamp_audit_cells(
            state.mutation.schema(),
            state.bitemporal,
            collection,
            row,
            stamp,
        )?;
    }
    let batch = written.iter().zip(stamps).map(|(row, stamp)| BatchRow {
        values: row,
        surrogate: None,
        stamp,
    });
    let conflict = if if_absent {
        BatchConflict::Skip
    } else {
        BatchConflict::Upsert
    };
    state
        .mutation
        .insert_batch(batch, conflict)
        .map_err(columnar_err_to_lite)?;
    let after = state.mutation.memtable().row_count();
    let mut actual = Vec::with_capacity(after - before);
    let mut effects = Vec::with_capacity(after - before);
    for index in before..after {
        let row = state
            .mutation
            .memtable()
            .get_row(index)
            .map_err(columnar_err_to_lite)?
            .ok_or_else(|| LiteError::Storage {
                detail: format!("columnar insert on '{collection}' lost appended row {index}"),
            })?;
        let row_index = u32::try_from(index).map_err(|_| LiteError::ProgramLimitExceeded {
            detail: format!("columnar inserted row offset {index} exceeds u32"),
        })?;
        let location = nodedb_columnar::pk_index::RowLocation {
            segment_id: state.mutation.memtable_segment_id(),
            row_index,
        };
        let ordinal = state
            .mutation
            .sys_from_at(location)
            .ok_or_else(|| LiteError::Storage {
                detail: format!("columnar insert on '{collection}' appended an unstamped row"),
            })?;
        effects.push(super::prepared_rows::row_effect(
            state, &row, ordinal, false,
        )?);
        actual.push(row);
    }
    if !actual.is_empty() {
        state.memtable_changed();
    }
    Ok((actual, effects))
}
