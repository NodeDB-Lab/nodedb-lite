// SPDX-License-Identifier: Apache-2.0

//! Checkpoint serialization and restoration for
//! [`FtsCollectionManager`](crate::engine::fts::FtsCollectionManager).
//!
//! Persists the full in-memory FTS state so that a cold open can load the
//! index without re-tokenizing source documents. `format` documents the
//! storage layout.

pub(crate) mod format;
mod keys;
mod payload;
mod restore;
mod restore_index;
mod serialize;
#[cfg(test)]
mod test_storage;
mod trust;
mod write;

pub(crate) use restore::{restore_fts, restore_fts_with_mode};
#[cfg(test)]
pub(crate) use serialize::serialize_fts;
pub(crate) use serialize::{FtsFlushCapture, serialize_fts_selective};
pub(crate) use trust::{
    checkpoint_compatible, checkpoint_incomplete_op, persist_checkpoint_complete,
    persist_checkpoint_incomplete,
};
#[cfg(test)]
pub(crate) use write::write_serialized_fts;
pub(crate) use write::write_serialized_fts_selective;
