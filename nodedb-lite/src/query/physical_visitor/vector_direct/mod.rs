// SPDX-License-Identifier: Apache-2.0
//! Vector-primary statement preparation.

#[cfg(feature = "vector")]
mod apply;
#[cfg(feature = "vector")]
mod block;
mod common;
pub(crate) mod metadata;
#[cfg(feature = "vector")]
mod mutate;
#[cfg(all(feature = "vector", not(target_arch = "wasm32")))]
pub(crate) mod outbound;
#[cfg(feature = "vector")]
mod row;
#[cfg(feature = "vector")]
pub(crate) mod statement;
#[cfg(feature = "vector")]
mod truncate;
#[cfg(feature = "vector")]
mod write;

#[cfg(feature = "vector")]
pub(crate) use mutate::vector_direct_mutation;
#[cfg(feature = "vector")]
pub(crate) use truncate::{configured_buckets, stage_collection_clear};
#[cfg(feature = "vector")]
pub(crate) use write::{DirectWriteArgs, vector_direct_batch};

#[cfg(all(test, feature = "vector"))]
mod statement_tests;
