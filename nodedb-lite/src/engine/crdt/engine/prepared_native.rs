// SPDX-License-Identifier: BUSL-1.1

//! Stage movable-list edits and version restores in a private fork.

use loro::{LoroValue, VersionVector};
use nodedb_crdt::CrdtState;

use crate::error::LiteError;

use super::prepared::{PreparedBacking, PreparedCrdtUnit};
use super::types::CrdtEngine;

/// One edit of a row's movable list.
#[derive(Debug, Clone, Copy)]
pub enum CrdtListEdit<'a> {
    /// Insert a new map block at `index`. Each field keeps its exact type.
    Insert {
        list_path: &'a str,
        index: usize,
        fields: &'a [(String, LoroValue)],
    },
    /// Delete the block at `index`.
    Delete { list_path: &'a str, index: usize },
    /// Move the block at `from_index` to `to_index`.
    Move {
        list_path: &'a str,
        from_index: usize,
        to_index: usize,
    },
}

impl CrdtEngine {
    /// Apply `edit` to the movable list of row `document_id` in the fork.
    ///
    /// The edit stages one outbound delta. Every refusal (absent row,
    /// unresolved path, plain list, index out of bounds) comes before the
    /// first operation. An error invalidates the candidate. Drop it before
    /// retrying.
    pub fn stage_list_edit(
        &mut self,
        unit: &mut PreparedCrdtUnit,
        document_id: &str,
        edit: CrdtListEdit<'_>,
    ) -> Result<(), LiteError> {
        let collection = unit.collection.clone();
        let input_bytes = match edit {
            CrdtListEdit::Insert {
                list_path, fields, ..
            } => fields.iter().fold(list_path.len(), |bytes, (name, value)| {
                bytes
                    .saturating_add(name.len())
                    .saturating_add(super::row_write::encoded_value_estimate(value))
            }),
            CrdtListEdit::Delete { list_path, .. } | CrdtListEdit::Move { list_path, .. } => {
                list_path.len()
            }
        };
        if matches!(unit.backing, PreparedBacking::Local(_)) {
            self.check_unit_owner(unit)?;
            unit.check_valid()?;
            unit.valid = false;
            unit.reserve(input_bytes.saturating_mul(4).saturating_add(512))?;
            let deep = match &mut unit.backing {
                PreparedBacking::Local(local) => {
                    local.apply_list_edit(&collection, document_id, edit)?
                }
                PreparedBacking::Crdt { .. } => unreachable!(),
            };
            unit.record_touched_row(document_id.to_owned(), deep)?;
            unit.valid = true;
            return Ok(());
        }
        self.apply_to_unit(unit, document_id, input_bytes, |state| match edit {
            CrdtListEdit::Insert {
                list_path,
                index,
                fields,
            } => state
                .list_insert_fields(&collection, document_id, list_path, index, fields)
                .map_err(|error| LiteError::crdt("list_insert", error)),
            CrdtListEdit::Delete { list_path, index } => state
                .list_delete(&collection, document_id, list_path, index)
                .map_err(|error| LiteError::crdt("list_delete", error)),
            CrdtListEdit::Move {
                list_path,
                from_index,
                to_index,
            } => state
                .list_move(&collection, document_id, list_path, from_index, to_index)
                .map_err(|error| LiteError::crdt("list_move", error)),
        })
    }

    /// Restore row `document_id` in the fork to its state at `version`,
    /// with a forward mutation.
    ///
    /// The restore is a local write. Its operations stage one outbound
    /// delta, which [`PreparedCrdtUnit::pending_deltas`] holds. A live row
    /// that already matches stages nothing. Local-only mode keeps no
    /// history, so it refuses the restore. An error invalidates the
    /// candidate. Drop it before retrying.
    pub fn stage_restore_to_version(
        &mut self,
        unit: &mut PreparedCrdtUnit,
        document_id: &str,
        version: &VersionVector,
    ) -> Result<(), LiteError> {
        self.check_history_available("RestoreToVersion")?;
        let collection = unit.collection.clone();
        self.apply_to_unit(unit, document_id, 0, |state| {
            state
                .restore_to_version(&collection, document_id, version)
                .map(drop)
                .map_err(|error| LiteError::crdt("restore to version", error))
        })
    }

    /// Run `body` on the fork as one write of row `document_id`, then stage
    /// the operations it authored as one outbound delta and track the row.
    ///
    /// `input_bytes` estimates what `body` writes. An error invalidates the
    /// candidate.
    fn apply_to_unit(
        &mut self,
        unit: &mut PreparedCrdtUnit,
        document_id: &str,
        input_bytes: usize,
        body: impl FnOnce(&CrdtState) -> Result<(), LiteError>,
    ) -> Result<(), LiteError> {
        self.check_unit_owner(unit)?;
        unit.check_valid()?;
        unit.valid = false;
        unit.reserve(input_bytes.saturating_mul(4).saturating_add(512))?;
        if unit.sync {
            let sync_state = match &unit.backing {
                PreparedBacking::Crdt {
                    sync_state: Some(sync_state),
                    ..
                } => sync_state,
                _ => {
                    return Err(LiteError::BadRequest {
                        detail: format!(
                            "CRDT candidate '{}' is missing its sync-authoring state",
                            unit.collection
                        ),
                    });
                }
            };
            let before = sync_state.local_op_counter();
            body(sync_state)?;
            let after = sync_state.local_op_counter();
            self.stage_local_range(
                unit,
                document_id,
                before,
                after,
                "prepared write delta export",
            )?;
        } else {
            let state = match &unit.backing {
                PreparedBacking::Crdt { state, .. } => state,
                PreparedBacking::Local(_) => {
                    return Err(super::cell::history_unavailable_error("PreparedMutation"));
                }
            };
            body(state)?;
        }
        unit.track_row(document_id.to_owned())?;
        unit.valid = true;
        Ok(())
    }
}

#[cfg(test)]
#[path = "prepared_native_tests.rs"]
mod tests;
