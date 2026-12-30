// SPDX-License-Identifier: Apache-2.0
pub mod checkpoint;
mod checkpoint_payload;
pub(crate) mod clear;
pub(crate) mod dirty;
pub mod index;
pub mod key;
mod live;
pub mod manager;
pub(crate) mod mutation;
pub(crate) mod prepared;
#[cfg(all(test, feature = "sql"))]
mod snapshot_tests;
pub(crate) mod source;
mod source_rows;
pub mod state;
pub(crate) mod trust;

pub use index::{SparseHit, SparseInvertedIndex};
pub use key::SparseIndexKey;
pub use manager::SparseVectorManager;
pub use state::SparseVectorState;
