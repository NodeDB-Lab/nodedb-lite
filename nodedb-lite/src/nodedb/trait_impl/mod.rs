// SPDX-License-Identifier: Apache-2.0

//! `NodeDb` trait implementation for `NodeDbLite`, split by concern.
//!
//! - `dispatch`: the single `impl NodeDb for NodeDbLite<S>` block.
//! - `graph_dispatch`: the single `impl NodeDbGraph for NodeDbLite<S>` block.
//! - `vector` / `graph` / `document` / `sql_lifecycle` / `crdt_list`:
//!   inherent helpers the dispatch block delegates to, one file per domain.

mod crdt_list;
mod dispatch;
mod document;
#[cfg(all(feature = "vector", feature = "sql"))]
mod document_batch;
mod document_cas;
#[cfg(feature = "vector")]
mod document_vector;
#[cfg(feature = "graph")]
mod graph;
#[cfg(not(feature = "graph"))]
mod graph_disabled;
#[cfg(feature = "graph")]
mod graph_dispatch;
#[cfg(feature = "graph")]
mod graph_traversal;
#[cfg(feature = "graph")]
mod graph_walk;
mod sql_lifecycle;
#[cfg(feature = "sql")]
mod txn;
mod txn_trait;
#[cfg(feature = "vector")]
mod vector;
#[cfg(feature = "vector")]
mod vector_ids;

pub(in crate::nodedb) use document::rls_admits_doc;
#[cfg(all(feature = "vector", feature = "sql"))]
pub use document_batch::BatchItem;
pub(crate) use document_cas::DOC_CAS_VERSION_FIELD;
