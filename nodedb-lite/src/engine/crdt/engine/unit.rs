// SPDX-License-Identifier: BUSL-1.1

//! Row writes to one collection that apply as one unit.
//!
//! A unit captures the image of every row before its first write. A row
//! write that fails puts the unit's earlier rows back before its error
//! returns. A caller whose later step fails reverts the whole unit with
//! [`CrdtEngine::revert_unit`].
//!
//! Loro cannot roll back, so the undo is a set of compensating operations.
//! They reach the sync queue like any write, and every replica converges on
//! the rows as they stood before the unit.

use nodedb_crdt::CrdtState;
use nodedb_crdt::state::RowImage;

use crate::error::LiteError;

use super::rollback::Rollback;
use super::types::{CrdtEngine, CrdtField, CrdtRowOp, CrdtRowWrite};

/// One row write of a unit.
#[derive(Debug, Clone, Copy)]
pub enum CrdtUnitWrite<'a> {
    /// Replace the row's scalar fields with exactly these, as `upsert` does.
    Upsert(&'a [CrdtField<'a>]),
    /// Merge scalar fields while retaining unassigned fields.
    SetFields(&'a [CrdtField<'a>]),
    /// Remove the row. An absent row stays absent.
    Delete,
}

/// The rows a unit wrote, each with its image from before the unit.
#[derive(Debug)]
#[must_use = "a unit that a later step refuses must be reverted"]
pub struct CrdtUnit {
    collection: String,
    rows: Vec<(String, RowImage)>,
}

impl CrdtEngine {
    /// Apply `rows` to `collection` as one unit.
    ///
    /// Unique-index checks and every row image run before the first write,
    /// so their refusal writes nothing. A row write that fails reverts the
    /// rows written before it, then returns its error.
    pub fn apply_unit(
        &mut self,
        collection: &str,
        rows: &[(&str, CrdtUnitWrite<'_>)],
    ) -> Result<CrdtUnit, LiteError> {
        let upserts: Vec<CrdtRowOp<'_>> = rows
            .iter()
            .filter_map(|&(id, write)| match write {
                CrdtUnitWrite::Upsert(fields) => {
                    Some((CrdtRowWrite::Upsert, collection, id, fields))
                }
                CrdtUnitWrite::SetFields(fields) => {
                    Some((CrdtRowWrite::SetFields, collection, id, fields))
                }
                CrdtUnitWrite::Delete => None,
            })
            .collect();
        self.check_unique_writes(&upserts)?;

        let images = {
            let state = self.state_mut(collection)?;
            rows.iter()
                .map(|&(id, _)| {
                    state
                        .row_image(collection, id)
                        .map_err(|e| LiteError::crdt("unit row image capture", e))
                })
                .collect::<Result<Vec<_>, _>>()?
        };

        let mut unit = CrdtUnit {
            collection: collection.to_string(),
            rows: Vec::with_capacity(rows.len()),
        };
        for (&(id, write), image) in rows.iter().zip(images) {
            let written = match write {
                // A failed upsert restores its own row image.
                CrdtUnitWrite::Upsert(fields) => self.with_delta_capture(
                    collection,
                    id,
                    "unit upsert",
                    Rollback::RowImage,
                    |state| {
                        state
                            .upsert(collection, id, fields)
                            .map_err(|e| LiteError::crdt("CRDT unit upsert", e))
                    },
                ),
                CrdtUnitWrite::SetFields(fields) => self.with_delta_capture(
                    collection,
                    id,
                    "unit set fields",
                    Rollback::RowImage,
                    |state| {
                        state
                            .set_fields(collection, id, fields)
                            .map_err(|e| LiteError::crdt("CRDT unit set fields", e))
                    },
                ),
                // A delete holds no row image of its own. The unit reverts
                // its row with the rest when it fails.
                CrdtUnitWrite::Delete => {
                    unit.rows.push((id.to_string(), image.clone()));
                    self.with_delta_capture(
                        collection,
                        id,
                        "unit delete",
                        Rollback::Keep,
                        |state| {
                            state
                                .delete(collection, id)
                                .map_err(|e| LiteError::crdt("CRDT unit delete", e))
                        },
                    )
                }
            };
            if let Err(error) = written {
                return Err(self.revert_after_error(unit, error));
            }
            if !matches!(write, CrdtUnitWrite::Delete) {
                unit.rows.push((id.to_string(), image));
            }
        }
        Ok(unit)
    }

    /// Put every row of `unit` back to its image from before the unit, last
    /// row first.
    ///
    /// Every row is tried. The first row that cannot be put back names the
    /// error, and that row keeps the unit's write.
    pub fn revert_unit(&mut self, unit: CrdtUnit) -> Result<(), LiteError> {
        let CrdtUnit { collection, rows } = unit;
        let mut first_error: Option<LiteError> = None;
        for (id, image) in rows.iter().rev() {
            let restored =
                self.with_delta_capture(&collection, id, "unit revert", Rollback::Keep, |state| {
                    restore_row(state, &collection, id, image)
                });
            if let Err(error) = restored
                && first_error.is_none()
            {
                first_error = Some(LiteError::Storage {
                    detail: format!(
                        "reverting row '{id}' of '{collection}' failed and the row keeps the \
                         unit's write: {error}"
                    ),
                });
            }
        }
        first_error.map_or(Ok(()), Err)
    }

    /// `error`, after the unit's rows are reverted. A revert that fails
    /// returns a storage error that names both errors.
    fn revert_after_error(&mut self, unit: CrdtUnit, error: LiteError) -> LiteError {
        match self.revert_unit(unit) {
            Ok(()) => error,
            Err(revert) => LiteError::Storage {
                detail: format!("{error}; {revert}"),
            },
        }
    }
}

/// Put `row` back to `image`.
///
/// A deleted row is no longer a map, so its scalar fields come back through
/// an upsert. Every other image goes through `restore_row_image`.
fn restore_row(
    state: &CrdtState,
    collection: &str,
    row: &str,
    image: &RowImage,
) -> Result<(), LiteError> {
    match image {
        RowImage::Fields(fields) if !state.row_exists(collection, row) => {
            let fields: Vec<CrdtField<'_>> = fields
                .iter()
                .map(|(name, value)| (name.as_str(), value.clone()))
                .collect();
            state.upsert(collection, row, &fields)
        }
        other => state.restore_row_image(collection, row, other),
    }
    .map_err(|e| LiteError::crdt("CRDT unit revert", e))
}

#[cfg(test)]
mod tests {
    use super::*;
    use loro::LoroValue;

    fn string(value: &str) -> LoroValue {
        LoroValue::String(value.to_string().into())
    }

    /// Replay every pending delta of `collection` into a fresh peer.
    fn replayed(engine: &CrdtEngine, collection: &str) -> CrdtState {
        let peer = CrdtState::new(CrdtEngine::collection_peer_id(2, collection)).unwrap();
        for delta in engine.pending_deltas() {
            if delta.collection == collection {
                peer.import(&delta.delta_bytes).unwrap();
            }
        }
        peer
    }

    #[test]
    fn a_unit_applies_upserts_and_deletes() {
        let mut engine = CrdtEngine::new(1).unwrap();
        engine.upsert("e", "old", &[("a", string("x"))]).unwrap();
        let fields = [("a", string("y"))];
        let _unit = engine
            .apply_unit(
                "e",
                &[
                    ("new", CrdtUnitWrite::Upsert(&fields)),
                    ("old", CrdtUnitWrite::Delete),
                ],
            )
            .unwrap();
        assert!(engine.exists("e", "new"));
        assert!(!engine.exists("e", "old"));
    }

    #[test]
    fn a_reverted_unit_restores_every_row_on_every_replica() {
        let mut engine = CrdtEngine::new(1).unwrap();
        engine.upsert("e", "kept", &[("a", string("x"))]).unwrap();
        let before_kept = engine.read("e", "kept");
        let fields = [("a", string("y"))];
        let unit = engine
            .apply_unit(
                "e",
                &[
                    ("fresh", CrdtUnitWrite::Upsert(&fields)),
                    ("kept", CrdtUnitWrite::Delete),
                ],
            )
            .unwrap();

        engine.revert_unit(unit).unwrap();

        assert!(!engine.exists("e", "fresh"));
        assert_eq!(engine.read("e", "kept"), before_kept);
        let peer = replayed(&engine, "e");
        assert!(!peer.row_exists("e", "fresh"));
        assert_eq!(peer.read_row("e", "kept"), before_kept);
    }

    #[test]
    fn a_field_merge_preserves_unassigned_fields_and_reverts_on_every_replica() {
        let mut engine = CrdtEngine::new(1).unwrap();
        engine
            .upsert(
                "docs",
                "row",
                &[("value", string("before")), ("kept", string("retained"))],
            )
            .unwrap();
        let before = engine.read("docs", "row");
        let assigned = [("value", string("after"))];
        let unit = engine
            .apply_unit("docs", &[("row", CrdtUnitWrite::SetFields(&assigned))])
            .unwrap();
        let Some(loro::LoroValue::Map(fields)) = engine.read("docs", "row") else {
            panic!("row excludes its field map");
        };
        assert_eq!(fields.get("kept"), Some(&string("retained")));
        assert_eq!(fields.get("value"), Some(&string("after")));
        engine.revert_unit(unit).unwrap();
        assert_eq!(engine.read("docs", "row"), before);
        assert_eq!(replayed(&engine, "docs").read_row("docs", "row"), before);
    }

    #[test]
    fn a_row_that_fails_reverts_the_rows_before_it() {
        let mut engine = CrdtEngine::new(1).unwrap();
        engine.upsert("e", "p", &[("a", string("x"))]).unwrap();
        let block: sonic_rs::Value = sonic_rs::from_str(r#"{"t":"b0"}"#).unwrap();
        engine.list_insert("e", "p", "blocks", 0, &block).unwrap();
        let before = engine.read("e", "p");

        let first = [("a", string("y"))];
        let refused = [("blocks", string("z"))];
        let err = engine
            .apply_unit(
                "e",
                &[
                    ("q", CrdtUnitWrite::Upsert(&first)),
                    ("p", CrdtUnitWrite::Upsert(&refused)),
                ],
            )
            .unwrap_err();

        assert!(matches!(err, LiteError::TypeMismatch { .. }), "{err:?}");
        assert!(!engine.exists("e", "q"), "the earlier row is reverted");
        assert_eq!(engine.read("e", "p"), before);
        assert!(!replayed(&engine, "e").row_exists("e", "q"));
    }
}
