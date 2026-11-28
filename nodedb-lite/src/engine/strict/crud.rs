//! CRUD operations for strict document collections.

use nodedb_types::value::Value;

use crate::error::LiteError;

use super::engine::{CollectionState, strict_err_to_lite};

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
