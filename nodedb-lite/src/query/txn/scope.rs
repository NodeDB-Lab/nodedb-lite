// SPDX-License-Identifier: Apache-2.0

//! The block of the statement that runs on this task.
//!
//! A statement of a block that holds the block's locks runs with the block
//! in task-local scope. Paths that carry no execution context find the
//! block here: KV reads and writes, and text and hybrid searches.

use std::sync::Arc;

use super::block::TxnBlock;

tokio::task_local! {
    static SCOPED_BLOCK: Arc<TxnBlock>;
}

/// Run `statement` with `block` in task-local scope.
pub(crate) async fn scope<F: std::future::Future>(block: Arc<TxnBlock>, statement: F) -> F::Output {
    SCOPED_BLOCK.scope(block, statement).await
}

/// The block of the statement running on this task. `None` outside a block.
pub(crate) fn scoped_block() -> Option<Arc<TxnBlock>> {
    SCOPED_BLOCK.try_with(Arc::clone).ok()
}
