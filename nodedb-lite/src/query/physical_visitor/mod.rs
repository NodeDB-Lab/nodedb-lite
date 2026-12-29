// SPDX-License-Identifier: Apache-2.0
pub(crate) mod adapter;
#[cfg(feature = "fts")]
mod text_config;
#[cfg(feature = "fts")]
mod text_op;
pub(crate) mod vector_direct;
#[cfg(feature = "vector")]
mod vector_index;
#[cfg(feature = "vector")]
mod vector_op;
#[cfg(feature = "vector")]
mod vector_sparse;
#[cfg(feature = "vector")]
mod vector_write;

pub(crate) use adapter::LiteDataPlaneVisitor;
#[cfg(feature = "array")]
pub(crate) use adapter::execute_surrogate_scan;
#[cfg(feature = "vector")]
pub(crate) use vector_direct::stage_collection_clear;
