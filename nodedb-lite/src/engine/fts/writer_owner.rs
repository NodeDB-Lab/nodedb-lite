// SPDX-License-Identifier: Apache-2.0

//! The writer that holds the mutation gate for an open transaction block.
//!
//! A block keeps the gate from its first write to its end. A write through
//! any other entry point waits for the gate. When that write runs on the
//! block's own task, it waits for itself, so the gate refuses it instead.

use std::sync::Mutex;

use crate::nodedb::LockExt;

/// The identity of the code that drives a block.
///
/// A Tokio task is named by its task id. Code outside any task, such as a
/// future driven by `block_on`, is named by its thread.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum WriterIdentity {
    Task(tokio::task::Id),
    Thread(std::thread::ThreadId),
}

impl WriterIdentity {
    /// The identity of the calling code.
    pub(crate) fn current() -> Self {
        match tokio::task::try_id() {
            Some(id) => Self::Task(id),
            None => Self::Thread(std::thread::current().id()),
        }
    }
}

/// The driver of the open block that holds the mutation gate, if any.
#[derive(Default)]
pub(crate) struct BlockOwner {
    owner: Mutex<Option<WriterIdentity>>,
}

impl BlockOwner {
    /// Name the calling code as the driver of the block that holds the gate.
    pub(crate) fn claim(&self) {
        *self.owner.lock_or_recover() = Some(WriterIdentity::current());
    }

    /// Forget the driver. Call before the block releases the gate.
    pub(crate) fn release(&self) {
        *self.owner.lock_or_recover() = None;
    }

    /// Whether the calling code drives the block that holds the gate.
    pub(crate) fn is_caller(&self) -> bool {
        *self.owner.lock_or_recover() == Some(WriterIdentity::current())
    }
}

#[cfg(all(test, not(target_arch = "wasm32")))]
mod tests {
    use super::*;

    #[tokio::test]
    async fn the_claiming_code_is_the_caller_and_another_task_is_not() {
        let owner = std::sync::Arc::new(BlockOwner::default());
        assert!(!owner.is_caller());
        owner.claim();
        assert!(owner.is_caller());
        let other = std::sync::Arc::clone(&owner);
        let seen = tokio::spawn(async move { other.is_caller() })
            .await
            .expect("task runs");
        assert!(!seen);
        owner.release();
        assert!(!owner.is_caller());
    }
}
