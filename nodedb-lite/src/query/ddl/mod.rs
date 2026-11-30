//! DDL statement interception and dispatch for the Lite query engine.

pub mod alter;
mod column_lex;
pub mod columnar;
mod composite_key;
pub mod continuous_agg;
pub mod convert;
pub mod dispatch;
pub mod document;
pub mod engine_meta;
pub mod htap;
mod identity;
#[cfg(test)]
mod identity_tests;
pub mod kv;
pub mod parser;
// Purges arrive through the sync client, which wasm32 builds do not have.
#[cfg(not(target_arch = "wasm32"))]
mod purge;
mod reserved;
mod schemaless_columns;
pub(crate) mod search_index;
pub(crate) mod sorted_index;
mod spatial_ref_sys;
pub mod strict;
mod strict_retire;
#[cfg(test)]
mod tests;
pub mod timeseries;
#[cfg(test)]
mod timeseries_identity_tests;
mod tokens;

pub(in crate::query) use convert::default_convert_schema;
pub(crate) use parser::describe_strict_collection;
