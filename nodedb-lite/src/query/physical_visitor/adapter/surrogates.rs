// SPDX-License-Identifier: Apache-2.0

//! Array surrogate scans for physical prefilters.

use crate::engine::array::published::array_state_for_read;
use crate::error::LiteError;
use crate::runtime::now_millis_i64;
use crate::storage::engine::StorageEngine;
use nodedb_array::query::slice::Slice;
use std::sync::Arc;

/// Decode a msgpack-encoded `Slice` for array `name` and run a surrogate
/// bitmap scan against the array engine, returning the set of surrogates
/// for all live cells that match the slice predicate.
pub(crate) async fn execute_surrogate_scan<S: StorageEngine>(
    array_state: &Arc<tokio::sync::Mutex<crate::engine::array::engine::ArrayEngineState>>,
    storage: &Arc<S>,
    name: &str,
    slice_bytes: &[u8],
) -> Result<roaring::RoaringBitmap, LiteError> {
    execute_surrogate_scan_at(array_state, storage, name, slice_bytes, now_millis_i64()).await
}

/// [`execute_surrogate_scan`] over the cells visible at `system_as_of`.
pub(crate) async fn execute_surrogate_scan_at<S: StorageEngine>(
    array_state: &Arc<tokio::sync::Mutex<crate::engine::array::engine::ArrayEngineState>>,
    storage: &Arc<S>,
    name: &str,
    slice_bytes: &[u8],
    system_as_of: i64,
) -> Result<roaring::RoaringBitmap, LiteError> {
    let slice: Slice =
        zerompk::from_msgpack(slice_bytes).map_err(|e| LiteError::Serialization {
            detail: format!("decode Slice predicate: {e}"),
        })?;
    let state = array_state_for_read(array_state, name)
        .await?
        .ok_or_else(|| LiteError::BadRequest {
            detail: format!("array '{name}' not found"),
        })?;
    state
        .surrogate_bitmap_scan(storage, name, slice.dim_ranges, system_as_of)
        .await
}
