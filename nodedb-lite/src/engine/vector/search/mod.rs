// SPDX-License-Identifier: Apache-2.0

//! Vector similarity search over one HNSW index, shared by `NodeDbLite` and
//! `LiteDataPlaneVisitor`.

#[cfg(feature = "sql")]
mod cut;
mod filter;
mod hydrate;
pub(crate) mod lazy_load;
mod rerank;
mod run;

#[cfg(feature = "sql")]
pub(crate) use cut::run_vector_search_at;
pub(crate) use filter::{NativeFields, fields_match};
pub(crate) use run::{AnnTuning, SearchFilter, VectorSearchRequest, run_vector_search};
