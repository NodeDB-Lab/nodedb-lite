// SPDX-License-Identifier: Apache-2.0
//! BroadcastJoin: small side is pre-materialized in `broadcast_data` or scanned
//! from `small_collection` if `broadcast_data` is empty.

use std::collections::HashMap;

use nodedb_types::SystemTimeScope;
use nodedb_types::result::QueryResult;
use nodedb_types::value::Value;

use crate::error::LiteError;
use crate::query::engine::LiteQueryEngine;
use crate::storage::engine::StorageEngine;

use super::common::scan_collection_with_columns;

use super::spec::{CollectionSide, JoinSpec};

pub async fn execute_broadcast_join<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    large: CollectionSide<'_>,
    small: CollectionSide<'_>,
    broadcast_data: &[u8],
    spec: &JoinSpec<'_>,
) -> Result<QueryResult, LiteError> {
    // A broadcast join carries no system-time scope: it reads current rows.
    let (large_columns, large_rows) =
        scan_collection_with_columns(engine, large.collection, SystemTimeScope::Current).await?;

    let (small_columns, small_rows): (Vec<String>, Vec<HashMap<String, Value>>) =
        if broadcast_data.is_empty() {
            scan_collection_with_columns(engine, small.collection, SystemTimeScope::Current).await?
        } else {
            (
                Vec::new(),
                zerompk::from_msgpack(broadcast_data).map_err(|e| LiteError::Serialization {
                    detail: format!("decode broadcast data: {e}"),
                })?,
            )
        };

    let spec = JoinSpec {
        left_columns: if spec.left_columns.is_empty() {
            &large_columns
        } else {
            spec.left_columns
        },
        right_columns: if spec.right_columns.is_empty() {
            &small_columns
        } else {
            spec.right_columns
        },
        ..*spec
    };
    super::emission::execute(
        large_rows,
        small_rows,
        small.alias,
        None,
        &spec,
        &engine.crs_context(),
    )
}
