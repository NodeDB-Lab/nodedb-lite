// SPDX-License-Identifier: Apache-2.0

//! Per-collection FTS manager for Lite, split by responsibility:
//! `registry` (state, keys, errors, checkpoint access), `index` (writes),
//! `search` (BM25 reads), `phrase` (exact phrase reads).

mod block;
mod block_reads;
mod cut;
mod dirty;
mod fields;
#[cfg(test)]
mod identity_tests;
pub mod index;
pub mod phrase;
mod policy;
mod prepared;
#[cfg(test)]
mod prepared_tests;
mod purge;
pub mod registry;
mod release;
mod replacement;
mod retained;
pub mod search;
#[cfg(test)]
mod snapshot_tests;
mod stage;
#[cfg(test)]
mod stage_tests;
mod stamp;
mod versioned;

pub(crate) use block::{BlockDocuments, BlockSearch};
pub(crate) use block_reads::BlockPhrase;
pub(crate) use cut::CutScope;
pub use index::whole_document_text;
pub(crate) use prepared::{PreparedCollectionMutation, PreparedTextRow, TextPreparation};
pub(crate) use registry::resident_index;
#[cfg(test)]
pub(crate) use registry::test_governor;
pub use registry::{FtsCollectionManager, FtsResult, index_key};
pub(crate) use replacement::CollectionReplacement;
pub(crate) use stamp::TextStamp;
