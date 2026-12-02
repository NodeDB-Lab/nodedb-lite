//! Shape schema-ordered rows for SQL projection.
//!
//! The private identity column is removed. `_ts_system` holds a system
//! ordinal in storage and reads as epoch milliseconds, as on Origin.

use nodedb_types::columnar::ColumnarSchema;
use nodedb_types::columnar::schema::TS_SYSTEM;
use nodedb_types::result::QueryResult;
use nodedb_types::value::Value;

use crate::error::LiteError;
use crate::nodedb::collection::identity::{load_descriptor, private_storage_index};
use crate::storage::engine::StorageEngine;

pub(super) async fn public_storage_rows<S: StorageEngine>(
    storage: &S,
    collection: &str,
    schema: &ColumnarSchema,
    mut result: QueryResult,
) -> Result<QueryResult, LiteError> {
    let private_index = load_descriptor(storage, collection)
        .await?
        .as_ref()
        .and_then(|descriptor| private_storage_index(descriptor, schema));
    if let Some(private_index) = private_index
        && let Some(column) = schema.columns.get(private_index)
        && result
            .columns
            .get(private_index)
            .is_some_and(|name| name == &column.name)
    {
        let index = private_index;
        result.columns.remove(index);
        for row in &mut result.rows {
            if index < row.len() {
                row.remove(index);
            }
        }
    }
    render_system_ms(&mut result);
    Ok(result)
}

/// Each `_ts_system` cell of `result` as epoch milliseconds.
fn render_system_ms(result: &mut QueryResult) {
    let Some(index) = result.columns.iter().position(|name| name == TS_SYSTEM) else {
        return;
    };
    for row in &mut result.rows {
        if let Some(Value::Integer(ordinal)) = row.get_mut(index) {
            *ordinal = nodedb_types::ordinal_to_ms(*ordinal);
        }
    }
}
