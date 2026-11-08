// SPDX-License-Identifier: Apache-2.0

//! Checked primary vector rows and authoritative per-index config.

mod config;
mod layout;
mod mutations;
mod rows;
pub(crate) mod validate;

pub use config::StoredVectorConfig;
pub(crate) use config::{
    check_source_authority, config_for_write, config_for_write_with_primary, load_config,
    mark_graph_changed, mark_graph_current, params_for_primary, valid_token,
};
pub(crate) use rows::rebuild_index;
pub(crate) use rows::{
    delete_collection_ops, list_collections, load_collection, put_op, remove_op,
};

pub(crate) use mutations::remove_with_config;

#[cfg(test)]
pub(crate) use rows::remove;
