// SPDX-License-Identifier: BUSL-1.1

//! The stored form of a local-only document: one row per document.

mod keys;
mod loro;
mod node;

pub(crate) use keys::{
    collection_from_lamport_key, collection_from_marker, local_collection_key,
    local_collection_prefix, local_lamport_key, local_lamport_prefix, local_row_key,
    local_row_prefix, row_from_key,
};
pub(crate) use loro::build_state;
pub(super) use loro::{
    RowShape, flat_row, insert_into_map, loro_error, nested_row, structural_copy,
};
pub(crate) use node::{
    StoredNode, decode_node, encode_node, loro_to_value, sorted_map_get, sorted_map_get_mut,
    sorted_map_remove, sorted_map_upsert,
};
