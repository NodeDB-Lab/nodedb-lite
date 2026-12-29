// SPDX-License-Identifier: Apache-2.0

//! Physical operation routing and admission context.

#[cfg(feature = "array")]
mod array;
#[cfg(feature = "columnar")]
mod columnar;
mod crdt;
mod document;
mod document_index;
#[cfg(feature = "graph")]
mod graph;
#[cfg(feature = "graph")]
mod graph_resolve;
mod kv;
mod lateral;
mod meta;
mod meta_unsupported;
pub(super) mod policy;
mod query;
mod query_unsupported;
mod read_visibility;
#[cfg(feature = "spatial")]
mod spatial;
mod timeseries;

#[cfg(feature = "array")]
mod surrogates;
mod visitor;

#[cfg(feature = "array")]
pub(crate) use surrogates::{execute_surrogate_scan, execute_surrogate_scan_at};
pub(crate) use visitor::{LiteDataPlaneVisitor, LitePhysicalFut};
