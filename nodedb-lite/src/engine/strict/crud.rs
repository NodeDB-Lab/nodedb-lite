//! CRUD operations for strict document collections.

use nodedb_types::Namespace;
use nodedb_types::value::Value;

use crate::engine::fts::ordinal_admission::OrdinalAdmission;
use crate::error::LiteError;
use crate::runtime::reserve_system_ordinals;
use crate::storage::engine::{StorageEngine, WriteOp};

use super::engine::{CollectionState, StrictEngine, strict_err_to_lite};
use super::history::{history_key, history_value};

impl<S: StorageEngine> StrictEngine<S> {
    // -- Write path --

    /// Insert a row into a strict collection.
    ///
    /// Validates schema, encodes as Binary Tuple, writes to storage keyed by PK.
    /// Returns an error if the PK already exists.
    ///
    /// For bitemporal collections, also writes an initial history entry so that
    /// the row's birth time is recorded in `Namespace::StrictHistory`.
    ///
    /// Every write of this engine draws its system-time ordinal under
    /// `admission`.
    pub(crate) async fn insert(
        &self,
        admission: OrdinalAdmission<'_>,
        collection: &str,
        values: &[Value],
    ) -> Result<(), LiteError> {
        self.insert_rows(
            admission,
            collection,
            std::slice::from_ref(&values.to_vec()),
        )
        .await
    }

    /// Insert rows as [`Self::insert`] does, all or none: a primary key that
    /// exists or repeats within `rows`, or a unique index the rows would
    /// break, refuses every row.
    ///
    /// On a bitemporal collection each row's birth history entry commits
    /// in the same storage batch as the row.
    pub(crate) async fn insert_rows(
        &self,
        admission: OrdinalAdmission<'_>,
        collection: &str,
        rows: &[Vec<Value>],
    ) -> Result<(), LiteError> {
        let state = self.get_state(collection)?;
        // A bitemporal row's slot 0 takes a system-time ordinal of one run.
        let stamped: Vec<Vec<Value>>;
        let rows: &[Vec<Value>] = if state.schema.bitemporal {
            let first = reserve_system_ordinals(admission, rows.len());
            stamped = rows
                .iter()
                .enumerate()
                .map(|(i, values)| stamp_system_from(values, first.saturating_add(i as i64)))
                .collect();
            &stamped
        } else {
            rows
        };
        let bitemporal = state.schema.bitemporal;
        let mut ops = Vec::with_capacity(if bitemporal {
            rows.len() * 2
        } else {
            rows.len()
        });
        let mut keys: std::collections::HashSet<Vec<u8>> = std::collections::HashSet::new();
        for values in rows {
            let tuple = state.encoder.encode(values).map_err(strict_err_to_lite)?;
            let key = state.storage_key(collection, values)?;
            if !keys.insert(key.clone())
                || self.storage.get(Namespace::Strict, &key).await?.is_some()
            {
                return Err(duplicate_primary_key(collection));
            }
            if bitemporal {
                // Slot 0 holds the row's system-time ordinal. A birth entry
                // ends at i64::MAX while the row is current.
                ops.push(WriteOp::Put {
                    ns: Namespace::StrictHistory,
                    key: history_key(
                        collection,
                        extract_system_from_values(values),
                        super::key::key_tail(collection, &key),
                    ),
                    value: history_value(&tuple, i64::MAX),
                });
            }
            ops.push(WriteOp::Put {
                ns: Namespace::Strict,
                key,
                value: tuple,
            });
        }
        self.commit(collection, ops).await
    }
}

/// The refusal of an insert whose primary key is stored or repeats.
pub(crate) fn duplicate_primary_key(collection: &str) -> LiteError {
    LiteError::BadRequest {
        detail: format!("duplicate primary key in collection '{collection}'"),
    }
}

/// Extract the system-time ordinal from slot 0 of a bitemporal row.
///
/// In a bitemporal strict schema, `__system_from_ms` is always at user-visible
/// index 0 of the `values` slice. The slot holds an ordinal in nanoseconds,
/// as in Origin. Returns 0 if the value is not an integer.
pub(super) fn extract_system_from_values(values: &[Value]) -> i64 {
    match values.first() {
        Some(Value::Integer(ordinal)) => *ordinal,
        _ => 0,
    }
}

/// `values` with slot 0, the system-time column, set to `ordinal`. The
/// engine stamps it: a client never chooses its own system time.
pub(super) fn stamp_system_from(values: &[Value], ordinal: i64) -> Vec<Value> {
    let mut stamped = values.to_vec();
    if let Some(slot) = stamped.first_mut() {
        *slot = Value::Integer(ordinal);
    }
    stamped
}

/// Decode a stored tuple to values in current schema order. A tuple written
/// under an older schema version is read with that version's columns and
/// padded with NULL for the columns added since.
pub(super) fn decode_tuple(state: &CollectionState, bytes: &[u8]) -> Result<Vec<Value>, LiteError> {
    let tuple_version = state
        .decoder
        .schema_version(bytes)
        .map_err(strict_err_to_lite)?;
    if tuple_version >= state.schema.version {
        return state.decoder.extract_all(bytes).map_err(strict_err_to_lite);
    }
    let old_col_count = state
        .version_column_counts
        .get(&(tuple_version as u16))
        .copied()
        .unwrap_or(state.schema.columns.len());
    let old_schema = nodedb_types::columnar::StrictSchema {
        columns: state.schema.columns[..old_col_count].to_vec(),
        version: tuple_version,
        dropped_columns: Vec::new(),
        bitemporal: state.schema.bitemporal,
    };
    let old_decoder = nodedb_strict::TupleDecoder::new(&old_schema);
    let mut values = old_decoder.extract_all(bytes).map_err(strict_err_to_lite)?;
    values.resize(state.schema.columns.len(), Value::Null);
    Ok(values)
}
