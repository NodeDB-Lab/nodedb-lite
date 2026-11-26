// SPDX-License-Identifier: Apache-2.0

//! The scope one call of a block's Rust API runs in.
//!
//! A call runs as a statement of the block does: with the block in
//! task-local scope and under the KV write-order lock the block holds. A
//! write takes the block's admission first, so the block's guards are held
//! before it stages.

use std::future::Future;
use std::sync::Arc;

use crate::engine::fts::coordinator::TextMutationPermit;
use crate::error::LiteError;
use crate::query::engine::LiteQueryEngine;
use crate::query::kv_ops::source::{WRITE_ORDER, WriteOrderLease};
use crate::query::txn::block::TxnBlock;
use crate::query::txn::stage::TxnStage;
use crate::storage::engine::StorageEngine;

/// One call of a block's Rust API.
pub(super) struct BlockCall {
    permit: Option<TextMutationPermit>,
    pub(super) block: Arc<TxnBlock>,
    order: Option<WriteOrderLease>,
}

impl BlockCall {
    /// A write call of `stage`. It takes the block's admission and guards.
    pub(super) async fn write<S: StorageEngine>(
        stage: &mut TxnStage,
        engine: &LiteQueryEngine<S>,
    ) -> Result<Self, LiteError> {
        let permit = stage.admit(engine).await?.clone();
        Ok(Self {
            permit: Some(permit),
            block: stage.block_arc(),
            order: stage.write_order()?,
        })
    }

    /// A read call of `stage`. It reads the block's own writes.
    pub(super) fn read(stage: &TxnStage) -> Result<Self, LiteError> {
        stage.drive();
        Ok(Self {
            permit: stage.permit().cloned(),
            block: stage.block_arc(),
            order: stage.write_order()?,
        })
    }

    /// The block's admission. A write call always holds it.
    pub(super) fn permit(&self) -> Result<&TextMutationPermit, LiteError> {
        self.permit.as_ref().ok_or_else(|| LiteError::Corrupted {
            detail: "a staged write runs without the block's admission".into(),
        })
    }

    /// Run `call` with the block in task-local scope, under the block's KV
    /// write-order lock once it holds one.
    pub(super) async fn run<F: Future>(&self, call: F) -> F::Output {
        match &self.order {
            Some(order) => {
                crate::query::txn::scope::scope(
                    Arc::clone(&self.block),
                    WRITE_ORDER.scope(Arc::clone(order), call),
                )
                .await
            }
            None => call.await,
        }
    }
}
