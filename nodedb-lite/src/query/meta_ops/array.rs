// SPDX-License-Identifier: Apache-2.0
//! Array DDL meta-ops: AlterArray, and the writer every SQL array write uses.

use nodedb_array::schema::ArraySchema;
use nodedb_types::result::QueryResult;
use nodedb_types::value::Value;

use crate::engine::array::alter::ArrayAlter;
use crate::engine::array::local_write::LocalArrayWriter;
use crate::error::LiteError;
use crate::query::engine::LiteQueryEngine;
use crate::storage::engine::StorageEngine;

impl<S: StorageEngine> LiteQueryEngine<S> {
    /// The writer every SQL array write goes through. It records each write
    /// for sync, as the `NodeDbLite` array API does.
    pub(crate) fn array_writer(&self) -> LocalArrayWriter<'_, S> {
        LocalArrayWriter {
            state: &self.array_state,
            storage: &self.storage,
            commits: &self.fts_state.commits,
            #[cfg(not(target_arch = "wasm32"))]
            outbound: self.array_outbound.as_deref(),
        }
    }
}

/// `AlterArray`: change an array's retention policy, georef or attr
/// metadata.
///
/// The change lands in the array catalog and the live array state together,
/// so the next flush, compact and read see it. A schema change reaches the
/// sync schema registry.
pub async fn handle_alter_array<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    name: &str,
    alter: ArrayAlter,
) -> Result<QueryResult, LiteError> {
    engine.array_writer().alter_array(name, alter).await?;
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
