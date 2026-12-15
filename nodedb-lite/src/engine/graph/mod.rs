// Re-export shared graph engine from nodedb-graph crate.
// The core CSR implementation lives in the shared crate.
// Lite checkpoints live in nodedb/core/flush/indexes.rs and restore through nodedb/core/open/restore/csr.rs.
pub(crate) mod checkpoint;
pub(crate) mod csr_unit;
pub(crate) mod edge;
pub mod history;
#[cfg(not(target_arch = "wasm32"))]
pub(crate) mod label_clear;
pub(crate) mod node_labels;
pub(crate) mod properties;
pub(crate) mod published;
#[cfg(test)]
mod snapshot_tests;
pub(crate) mod tracker;

pub use nodedb_graph::csr as index;
pub use nodedb_graph::traversal;

pub use nodedb_graph::{CsrIndex, Direction};
pub(crate) use published::CsrPublished;
