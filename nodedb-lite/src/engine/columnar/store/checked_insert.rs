//! Row insertion with complete-key duplicate checks under the collection lock.

use std::collections::HashSet;

use nodedb_columnar::mutation::{BatchConflict, BatchRow};
use nodedb_types::Value;

use super::segments::columnar_err_to_lite;
use super::state::ColumnarEngine;
use crate::error::LiteError;
use crate::storage::engine::StorageEngine;

impl<S: StorageEngine> ColumnarEngine<S> {
    pub(crate) fn insert_checked_batch(
        &self,
        collection: &str,
        rows: Vec<Vec<Value>>,
        check_duplicates: bool,
        if_absent: bool,
        system_from: Option<i64>,
    ) -> Result<Vec<Vec<Value>>, LiteError> {
        let state = self.lookup(collection)?;
        let mut state = Self::lock_state(&state)?;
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
        let first =
            system_from.unwrap_or_else(|| crate::runtime::reserve_system_ordinals(requested_rows));
        let batch = written
            .iter()
            .zip(row_indices)
            .map(|(row, index)| BatchRow {
                values: row,
                surrogate: None,
                stamp: first.saturating_add(index as i64),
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
        if !written.is_empty() {
            state.memtable_changed();
        }
        Ok(written)
    }
}
