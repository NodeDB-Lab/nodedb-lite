// SPDX-License-Identifier: BUSL-1.1

//! Immediate LoroMovableList block operations.
//!
//! Test fixtures only. A production list edit stages through
//! `CrdtEngine::stage_list_edit`.

use std::collections::HashMap;

use nodedb_types::Value;

use crate::error::LiteError;
use crate::nodedb::convert::owned_loro_fields;
use crate::query::document_ops::field_rules::PreparedFields;

use super::prepared_native::CrdtListEdit;
use super::rollback::Rollback;
use super::types::CrdtEngine;

impl CrdtEngine {
    /// Insert a new LoroMap block into a document's movable list at `index`.
    ///
    /// Each of `fields` enters Loro through `nodedb_crdt::loro_value`, so a
    /// nested object or array stays a `LoroValue::Map` / `LoroValue::List`
    /// and every other kind keeps its exact type.
    ///
    /// Every refusal (a field that does not encode, absent row, unresolved
    /// path, plain list) comes before the first operation. Only a Loro fault
    /// fails after the block is inserted. A row image holds no nested
    /// containers, so that partial block stays and reaches the sync queue
    /// with the error.
    pub fn list_insert(
        &mut self,
        collection: &str,
        document_id: &str,
        list_path: &str,
        index: usize,
        fields: &HashMap<String, Value>,
    ) -> Result<(), LiteError> {
        // The raw LoroDoc handle stays encapsulated inside CrdtState.
        // A list block is nested inside a row, not a row's declared fields.
        let field_values = owned_loro_fields(&PreparedFields::derived_ref(fields))?;
        if self.local_only {
            return self.apply_local_list_edit(
                collection,
                document_id,
                CrdtListEdit::Insert {
                    list_path,
                    index,
                    fields: &field_values,
                },
            );
        }

        self.with_delta_capture(
            collection,
            document_id,
            "list_insert",
            Rollback::Keep,
            |state| {
                state
                    .list_insert_fields(collection, document_id, list_path, index, &field_values)
                    .map_err(|e| LiteError::crdt("list_insert", e))
            },
        )
        .map(|_| ())
    }

    /// Delete a block from a document's movable list at `index`.
    pub fn list_delete(
        &mut self,
        collection: &str,
        document_id: &str,
        list_path: &str,
        index: usize,
    ) -> Result<(), LiteError> {
        if self.local_only {
            return self.apply_local_list_edit(
                collection,
                document_id,
                CrdtListEdit::Delete { list_path, index },
            );
        }
        self.with_delta_capture(
            collection,
            document_id,
            "list_delete",
            Rollback::Keep,
            |state| {
                state
                    .list_delete(collection, document_id, list_path, index)
                    .map_err(|e| LiteError::crdt("list_delete", e))
            },
        )
        .map(|_| ())
    }

    /// Move a block within a document's movable list from `from_index` to `to_index`.
    pub fn list_move(
        &mut self,
        collection: &str,
        document_id: &str,
        list_path: &str,
        from_index: usize,
        to_index: usize,
    ) -> Result<(), LiteError> {
        if self.local_only {
            return self.apply_local_list_edit(
                collection,
                document_id,
                CrdtListEdit::Move {
                    list_path,
                    from_index,
                    to_index,
                },
            );
        }
        self.with_delta_capture(
            collection,
            document_id,
            "list_move",
            Rollback::Keep,
            |state| {
                state
                    .list_move(collection, document_id, list_path, from_index, to_index)
                    .map_err(|e| LiteError::crdt("list_move", e))
            },
        )
        .map(|_| ())
    }

    fn apply_local_list_edit(
        &mut self,
        collection: &str,
        document_id: &str,
        edit: CrdtListEdit<'_>,
    ) -> Result<(), LiteError> {
        self.local_state_mut(collection, |local| {
            local.apply_list_edit(collection, document_id, edit)
        })??;
        self.sync_indexes(collection, [document_id])
    }
}

#[cfg(test)]
mod tests {
    use nodedb_types::error::{ErrorCode, NodeDbError};

    use super::*;

    fn engine_with_one_block() -> CrdtEngine {
        let mut engine = CrdtEngine::new(1).unwrap();
        engine
            .upsert("pages", "p", &[("a", loro::LoroValue::I64(1))])
            .unwrap();
        let block = HashMap::from([("t".to_string(), Value::String("b0".into()))]);
        engine
            .list_insert("pages", "p", "blocks", 0, &block)
            .unwrap();
        engine
    }

    #[test]
    fn a_block_index_out_of_bounds_is_a_data_exception() {
        let mut engine = engine_with_one_block();
        let pending_before = engine.pending_count();

        let err = engine.list_delete("pages", "p", "blocks", 5).unwrap_err();

        assert!(matches!(err, LiteError::DataException { .. }), "{err:?}");
        assert_eq!(NodeDbError::from(err).code(), ErrorCode::DATA_EXCEPTION);
        assert_eq!(engine.pending_count(), pending_before);
    }

    #[test]
    fn a_block_move_out_of_bounds_is_a_data_exception() {
        let mut engine = engine_with_one_block();
        let err = engine.list_move("pages", "p", "blocks", 0, 3).unwrap_err();
        assert_eq!(NodeDbError::from(err).code(), ErrorCode::DATA_EXCEPTION);
    }

    #[test]
    fn a_block_list_on_an_absent_row_is_an_undefined_object() {
        let mut engine = engine_with_one_block();
        let err = engine
            .list_delete("pages", "missing", "blocks", 0)
            .unwrap_err();
        assert_eq!(NodeDbError::from(err).code(), ErrorCode::UNDEFINED_OBJECT);
    }
}
