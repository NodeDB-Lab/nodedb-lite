// SPDX-License-Identifier: Apache-2.0
//! InlineHashJoin: both sides are pre-materialized msgpack bytes.

use std::collections::HashMap;

use nodedb_crs::CrsContext;
use nodedb_types::result::QueryResult;
use nodedb_types::value::Value;

use crate::error::LiteError;

use super::spec::JoinSpec;

pub fn execute_inline_hash_join(
    left_data: &[u8],
    right_data: &[u8],
    right_alias: Option<&str>,
    spec: &JoinSpec<'_>,
    crs: &CrsContext<'_>,
) -> Result<QueryResult, LiteError> {
    let left_rows = decode_msgpack_rows(left_data)?;
    let right_rows = decode_msgpack_rows(right_data)?;

    super::emission::execute(left_rows, right_rows, right_alias, None, spec, crs)
}

fn decode_msgpack_rows(bytes: &[u8]) -> Result<Vec<HashMap<String, Value>>, LiteError> {
    if bytes.is_empty() {
        return Ok(Vec::new());
    }
    zerompk::from_msgpack(bytes).map_err(|e| LiteError::Serialization {
        detail: format!("decode inline join data: {e}"),
    })
}
