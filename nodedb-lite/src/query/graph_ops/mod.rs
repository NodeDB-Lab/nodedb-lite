// SPDX-License-Identifier: Apache-2.0
#[cfg(feature = "graph")]
pub mod algorithms;
#[cfg(feature = "graph")]
mod algorithms_extra;
#[cfg(feature = "graph")]
pub mod edges;
#[cfg(feature = "graph")]
pub mod fusion;
#[cfg(feature = "graph")]
pub mod labels;
#[cfg(feature = "graph")]
pub mod match_engine;
#[cfg(feature = "graph")]
pub mod stats;
#[cfg(feature = "graph")]
pub mod temporal;
#[cfg(test)]
mod test_support;
#[cfg(feature = "graph")]
pub mod traversal;

#[cfg(test)]
pub(crate) use test_support::test_memory;
