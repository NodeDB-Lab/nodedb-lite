// SPDX-License-Identifier: Apache-2.0

//! One transaction block from its `BEGIN` to its `COMMIT`, `ROLLBACK` or Drop.
//!
//! The block takes the engine-wide text mutation admission at its first
//! write and holds it to the end. The block is then the only writer, so it
//! runs serializable with no read set. Readers outside the block read
//! published state and never wait for it.

use std::sync::Arc;

use crate::engine::fts::FtsState;
use crate::engine::fts::coordinator::{TextMutationGuard, TextMutationPermit};
use crate::error::{LiteError, TxnError};
use crate::nodedb::KvLocalState;
use crate::query::engine::LiteQueryEngine;
use crate::query::kv_ops::source::WriteOrderLease;
use crate::storage::engine::StorageEngine;
use crate::storage::pinned_read::SharedPin;
use crate::storage::snapshot::SnapshotCore;
use crate::storage::snapshot_scope::unscoped;

use super::block::{BlockCheckpoint, TxnBlock, TxnRegistry};

struct Savepoint {
    name: String,
    state: BlockCheckpoint,
}

/// The staged state and admission of one open transaction block.
pub(crate) struct TxnStage {
    registry: Arc<TxnRegistry>,
    /// The engine's text state, whose mutation gate the block holds.
    fts: Arc<FtsState>,
    /// The engine's KV state, whose write-order lock the block holds.
    kv: Arc<KvLocalState>,
    block: Arc<TxnBlock>,
    /// The block's admission, from its first write on.
    admission: Option<TextMutationGuard>,
    /// Snapshot pin captured lazily before the block's first write.
    pin: Option<SharedPin>,
    /// Whether the block executed a read under `pin` before its first write.
    has_read: bool,
    savepoints: Vec<Savepoint>,
}

/// Forgets the driver of a block when dropped.
///
/// Drop it while the block still holds its admission. A later release could
/// forget the driver of the next block.
struct DriverRelease<'a> {
    fts: &'a FtsState,
    kv: &'a KvLocalState,
}

impl Drop for DriverRelease<'_> {
    fn drop(&mut self) {
        self.kv.block_driver.release();
        self.fts.block_owner.release();
    }
}

impl TxnStage {
    /// An open block of `engine` with nothing staged and no admission.
    pub(crate) fn begin<S: StorageEngine>(engine: &LiteQueryEngine<S>) -> Self {
        Self {
            registry: Arc::clone(&engine.txn_blocks),
            fts: Arc::clone(&engine.fts_state),
            kv: Arc::clone(&engine.kv_local),
            block: Arc::new(TxnBlock::default()),
            admission: None,
            pin: None,
            has_read: false,
            savepoints: Vec::new(),
        }
    }

    /// Return the block's pinned snapshot, capturing one lazily on first use
    /// before the block's first write.
    pub(crate) async fn ensure_pin<S: StorageEngine>(
        &mut self,
        engine: &LiteQueryEngine<S>,
    ) -> Result<SharedPin, LiteError> {
        if let Some(pin) = &self.pin {
            pin.check_active()?;
            return Ok(SharedPin::clone(pin));
        }
        let pin = engine.capture_snapshot_pin().await?;
        self.pin = Some(SharedPin::clone(&pin));
        Ok(pin)
    }

    /// Record that the block ran a read under its snapshot pin.
    pub(crate) fn mark_read(&mut self) {
        self.has_read = true;
    }

    /// Take the engine's text mutation admission before the block's first write.
    ///
    /// A later write reuses it. Only one block or statement holds the
    /// admission at a time, so this waits while another one holds it. The
    /// block then takes the guards every one of its writes holds, as
    /// [`BlockState::begin_write`](super::block::BlockState::begin_write) orders them.
    ///
    /// The calling code becomes the block's driver. A write outside the
    /// block from the driver is then refused instead of waiting for itself.
    pub(crate) async fn admit<S: StorageEngine>(
        &mut self,
        engine: &LiteQueryEngine<S>,
    ) -> Result<&TextMutationPermit, LiteError> {
        let guard = match self.admission.take() {
            Some(guard) => guard,
            None => {
                let guard = engine.fts_state.admit_mutation().await?;
                if let Some(pin) = self.pin.take()
                    && self.has_read
                    && let Err(error) =
                        check_pin_serializable(&pin, &engine.fts_state.commits.snapshots)
                {
                    drop(pin);
                    let _ = guard.finish::<(), ()>(Ok(()));
                    return Err(error);
                }
                self.registry.open(guard.permit(), &self.block);
                guard
            }
        };
        let begun = match self.block.state() {
            Ok(mut state) => unscoped(state.begin_write(engine, guard.permit())).await,
            Err(error) => Err(error),
        };
        self.claim();
        let admission = self.admission.insert(guard);
        begun?;
        Ok(admission.permit())
    }

    /// Name the calling code as the block's driver, once the block holds
    /// the admission. A block can move between tasks, so each statement
    /// names its own.
    pub(crate) fn drive(&self) {
        if self.admission.is_some() {
            self.claim();
        }
    }

    /// Name the calling code as the driver of the text gate and the KV
    /// write-order lock the block holds.
    fn claim(&self) {
        self.fts.block_owner.claim();
        self.kv.block_driver.claim();
    }

    fn driver_release(&self) -> DriverRelease<'_> {
        DriverRelease {
            fts: &self.fts,
            kv: &self.kv,
        }
    }

    /// Release the admission `guard` with `result`. The driver is forgotten
    /// first, while the block still holds the gate.
    fn end_admission<T>(
        &self,
        guard: TextMutationGuard,
        result: Result<T, LiteError>,
    ) -> Result<T, LiteError> {
        drop(self.driver_release());
        guard.finish(result)
    }

    /// The KV write-order lock the block holds. A statement of the block
    /// runs under it, so its KV reads and writes do not wait for the block.
    pub(crate) fn write_order(&self) -> Result<Option<WriteOrderLease>, LiteError> {
        self.block.write_order()
    }

    /// The shared staged state, for a statement that keeps it in scope.
    pub(crate) fn block_arc(&self) -> Arc<TxnBlock> {
        Arc::clone(&self.block)
    }

    /// The block's admission. `None` before the block's first write.
    pub(crate) fn permit(&self) -> Option<&TextMutationPermit> {
        self.admission.as_ref().map(TextMutationGuard::permit)
    }

    /// The staged state the block's reads merge over published rows.
    pub(crate) fn block(&self) -> &TxnBlock {
        &self.block
    }

    /// Publish every staged write in one storage batch under one receipt.
    ///
    /// Schemaless, strict, columnar-family, KV and vector candidates all
    /// join the batch.
    /// A block that staged nothing publishes nothing.
    ///
    /// A caller can drop this future while the batch commits. The driver is
    /// then forgotten too, so the caller's later writes run.
    pub(crate) async fn commit<S: StorageEngine>(
        mut self,
        engine: &LiteQueryEngine<S>,
    ) -> Result<(), LiteError> {
        self.pin = None;
        let Some(guard) = self.admission.take() else {
            return Ok(());
        };
        // Declared after `guard`, so a dropped future releases the driver first.
        let release = self.driver_release();
        let result: Result<(), LiteError> = async {
            let staged = std::mem::take(&mut *self.block.state()?);
            super::commit::publish(engine, guard.permit(), staged).await
        }
        .await;
        drop(release);
        guard.finish(result)
    }

    /// Drop every staged write. Nothing reached storage, so the text
    /// checkpoint keeps its trust.
    pub(crate) fn rollback(mut self) -> Result<(), LiteError> {
        self.discard()
    }

    fn discard(&mut self) -> Result<(), LiteError> {
        self.pin = None;
        self.savepoints.clear();
        drop(std::mem::take(&mut *self.block.state()?));
        self.registry.close(&self.block);
        if let Some(guard) = self.admission.take() {
            self.end_admission(guard, Ok(()))?;
        }
        Ok(())
    }

    /// Record savepoint `name` over the block's staged state. A repeated
    /// name shadows the earlier savepoint until a release.
    pub(crate) fn savepoint(&mut self, name: String) -> Result<(), LiteError> {
        let state = self.block.state()?.checkpoint()?;
        self.savepoints.push(Savepoint { name, state });
        Ok(())
    }

    /// Release savepoint `name` and every later savepoint. The staged
    /// writes stay.
    pub(crate) fn release(&mut self, name: &str) -> Result<(), LiteError> {
        let index = self.position(name)?;
        self.savepoints.truncate(index);
        Ok(())
    }

    /// Return the staged state to savepoint `name`. The savepoint stays, and
    /// every later one is released.
    pub(crate) fn rollback_to(&mut self, name: &str) -> Result<(), LiteError> {
        let index = self.position(name)?;
        if let Some(savepoint) = self.savepoints.get(index) {
            self.block.state()?.restore(&savepoint.state)?;
        }
        self.savepoints.truncate(index + 1);
        Ok(())
    }

    /// The index of the latest savepoint named `name`.
    fn position(&self, name: &str) -> Result<usize, LiteError> {
        self.savepoints
            .iter()
            .rposition(|savepoint| savepoint.name == name)
            .ok_or(LiteError::from(TxnError::UnknownSavepoint {
                name: name.to_owned(),
            }))
    }
}

impl Drop for TxnStage {
    /// A block dropped without COMMIT rolls back.
    fn drop(&mut self) {
        self.pin = None;
        self.savepoints.clear();
        if let Ok(mut state) = self.block.state() {
            drop(std::mem::take(&mut *state));
        }
        self.registry.close(&self.block);
        if let Some(guard) = self.admission.take() {
            // Nothing staged reached storage, so the text checkpoint keeps its trust.
            let _kept: Result<(), LiteError> = self.end_admission(guard, Ok(()));
        }
    }
}

fn check_pin_serializable(pin: &SharedPin, snapshots: &SnapshotCore) -> Result<(), LiteError> {
    pin.check_active()?;
    let captured = pin.cut().source_seq;
    let current = snapshots.source_seq();
    if captured != current {
        return Err(TxnError::SerializationFailure {
            detail: format!(
                "could not serialize access due to concurrent update \
                 (captured source_seq {captured}, current {current}): retry the transaction"
            ),
        }
        .into());
    }
    Ok(())
}
