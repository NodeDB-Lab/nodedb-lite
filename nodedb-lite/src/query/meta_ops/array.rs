// SPDX-License-Identifier: Apache-2.0
//! Array DDL meta-ops: AlterArray.

use nodedb_array::schema::ArraySchema;
use nodedb_types::result::QueryResult;
use nodedb_types::value::Value;

use crate::engine::array::alter::ArrayAlter;
use crate::error::LiteError;
use crate::query::engine::LiteQueryEngine;
use crate::storage::engine::StorageEngine;

/// `AlterArray`: change an array's retention policy, georef or attr
/// metadata.
///
/// The change lands in the array catalog and the live array state together,
/// so the next flush, compact and read see it.
pub async fn handle_alter_array<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    name: &str,
    alter: ArrayAlter,
) -> Result<QueryResult, LiteError> {
    engine
        .array_state
        .lock()
        .await
        .alter_array(&engine.storage, name, alter)
        .await?;
    Ok(QueryResult {
        columns: vec!["array_id".into()],
        rows: vec![vec![Value::String(name.to_owned())]],
        rows_affected: 1,
        command: None,
    })
}

/// The schema `MetaOp::AlterArray.schema_msgpack` carries. `None` keeps the
/// schema.
pub fn decode_altered_schema(
    name: &str,
    schema_msgpack: Option<&[u8]>,
) -> Result<Option<ArraySchema>, LiteError> {
    schema_msgpack
        .map(|bytes| {
            zerompk::from_msgpack(bytes).map_err(|e| LiteError::Serialization {
                detail: format!("ALTER ARRAY {name}: decode schema: {e}"),
            })
        })
        .transpose()
}
