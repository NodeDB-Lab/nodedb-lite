// SPDX-License-Identifier: Apache-2.0
//! Vector-primary statement preparation.

mod apply;
mod block;
mod common;
pub(crate) mod metadata;
mod mutate;
#[cfg(not(target_arch = "wasm32"))]
pub(crate) mod outbound;
mod row;
pub(crate) mod statement;
mod truncate;
mod write;

pub(crate) use mutate::vector_direct_mutation;
#[cfg(not(target_arch = "wasm32"))]
pub(crate) use truncate::clear_collection_indexes;
pub(crate) use truncate::{configured_buckets, stage_collection_clear};
pub(crate) use write::{DirectWriteArgs, vector_direct_batch};

#[cfg(test)]
mod statement_tests;
