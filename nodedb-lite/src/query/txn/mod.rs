// SPDX-License-Identifier: Apache-2.0

#[cfg(feature = "sql")]
pub(crate) mod batch;
#[cfg(feature = "sql")]
pub(crate) mod block;
#[cfg(all(feature = "sql", feature = "columnar"))]
pub(crate) mod columnar;
#[cfg(feature = "sql")]
mod commit;
#[cfg(feature = "sql")]
pub(crate) mod execute;
#[cfg(feature = "graph")]
pub(crate) mod graph;
#[cfg(feature = "sql")]
pub(crate) mod kv;
#[cfg(feature = "sql")]
mod overlays;
#[cfg(feature = "sql")]
pub(crate) mod routing;
#[cfg(feature = "sql")]
pub(crate) mod scope;
#[cfg(all(test, feature = "sql"))]
mod snapshot_tests;
#[cfg(feature = "sql")]
pub(crate) mod sparse;
#[cfg(feature = "sql")]
pub(crate) mod stage;
#[cfg(all(feature = "sql", feature = "fts"))]
pub(crate) mod text;
#[cfg(feature = "sql")]
pub(crate) mod truncate;
#[cfg(feature = "sql")]
pub(crate) mod typed_view;
#[cfg(all(feature = "sql", feature = "vector"))]
pub(crate) mod vector;
#[cfg(feature = "sql")]
pub(crate) mod view;

#[cfg(feature = "sql")]
pub use nodedb_sql::txn_control as control;
