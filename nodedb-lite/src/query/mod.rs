#[cfg(feature = "sql")]
pub(crate) mod assignments;
#[cfg(feature = "sql")]
pub mod catalog;
#[cfg(all(feature = "sql", feature = "array"))]
mod catalog_array;
#[cfg(feature = "sql")]
pub(crate) mod catalog_columns;
#[cfg(feature = "sql")]
mod catalog_resolve;
#[cfg(feature = "sql")]
pub mod coerce;
#[cfg(feature = "sql")]
mod columnar_defaults;
#[cfg(all(feature = "sql", feature = "columnar"))]
pub mod columnar_dml;
mod columnar_identity;
#[cfg(all(feature = "sql", feature = "columnar"))]
pub mod columnar_ops;
mod columnar_projection;
#[cfg(feature = "sql")]
pub mod crdt_ops;
#[cfg(feature = "sql")]
pub mod ddl;
#[cfg(feature = "sql")]
pub(crate) mod declared_value;
#[cfg(feature = "sql")]
pub(crate) mod dml_targets;
pub mod document_ops;
pub(crate) mod document_rows;
#[cfg(feature = "sql")]
pub mod engine;
#[cfg(feature = "sql")]
pub(crate) mod engine_dml;
#[cfg(feature = "sql")]
mod engine_execute;
#[cfg(feature = "sql")]
pub(crate) mod engine_read;
#[cfg(all(test, feature = "sql"))]
pub(crate) mod engine_test_support;
#[cfg(feature = "sql")]
pub(crate) mod expr_convert;
#[cfg(feature = "sql")]
pub(crate) mod filter_convert;
#[cfg(feature = "sql")]
pub(crate) mod generated_columns;
#[cfg(all(feature = "sql", feature = "graph"))]
pub(crate) mod graph_ops;
pub mod kv_ops;
#[cfg(feature = "sql")]
pub mod meta_ops;
pub(crate) mod msgpack_helpers;
#[cfg(feature = "sql")]
pub(crate) mod on_conflict;
#[cfg(feature = "sql")]
pub(crate) mod payload_filter;
#[cfg(feature = "sql")]
pub(crate) mod physical_visitor;
#[cfg(feature = "sql")]
pub mod query_ops;
#[cfg(feature = "sql")]
pub(crate) mod scan_filter_convert;
#[cfg(feature = "sql")]
pub(crate) mod search_cut;
#[cfg(feature = "sql")]
pub(crate) mod sparse_writes;
#[cfg(all(feature = "sql", feature = "spatial"))]
pub mod spatial_ops;
#[cfg(feature = "sql")]
mod statement_rows;
#[cfg(all(test, feature = "sql"))]
mod statement_rows_tests;
#[cfg(feature = "sql")]
mod statement_scan;
#[cfg(feature = "sql")]
pub mod strict_dml;
#[cfg(all(feature = "sql", feature = "columnar"))]
pub(crate) mod system_cut;
#[cfg(test)]
pub(crate) mod test_storage;
#[cfg(feature = "sql")]
pub(crate) mod text_index;
#[cfg(feature = "sql")]
pub mod timeseries_ops;
#[cfg(feature = "sql")]
pub(crate) mod truncate;
pub mod txn;
pub(crate) mod value_identity;
pub(crate) mod value_utils;
#[cfg(all(feature = "sql", feature = "vector"))]
pub(crate) mod vector_source;
#[cfg(feature = "sql")]
mod visitor;

#[cfg(feature = "sql")]
pub use engine::{LiteQueryEngine, LiteQueryEngineParams};
