//! `SyncDelegate` implementation — bridges the sync transport to NodeDbLite's engines.

#[cfg(feature = "array")]
mod array;
#[cfg(all(not(target_arch = "wasm32"), feature = "array"))]
mod array_catch_up_impl;
#[cfg(not(feature = "array"))]
mod array_disabled;
#[cfg(not(target_arch = "wasm32"))]
pub(in crate::nodedb) mod catch_up_impl;
mod columnar_handlers;
mod definition_apply;
mod delegate_impl;
mod fts_handlers;
mod import_collection_schema;
mod incarnation;
mod kv_handlers;
mod outbound_state;
mod producer_state;
#[cfg(not(target_arch = "wasm32"))]
mod purge;
mod reject;
#[cfg(not(target_arch = "wasm32"))]
mod shape_snapshot;
mod spatial_handlers;
mod timeseries_handlers;
mod vector_handlers;
