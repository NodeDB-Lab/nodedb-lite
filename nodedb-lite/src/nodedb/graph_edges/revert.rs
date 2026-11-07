// SPDX-License-Identifier: Apache-2.0

//! The undo of an edge unit's in-memory steps after a later step fails.
//!
//! [`MemorySteps`] owns the CSR pass and the CRDT unit until the unit
//! commits. A unit that fails reverts them through it. A unit whose future
//! is dropped mid-await reverts them on drop, so a cancelled unit writes no
//! edge either. The unit holds its collection's write gate until after the
//! revert, so the revert never meets a concurrent unit's write.

use crate::engine::crdt::engine::CrdtUnit;
use crate::engine::graph::csr_unit::{CsrChange, revert_csr_pass};
use crate::error::LiteError;
use crate::nodedb::{LockExt, NodeDbLite};
use crate::storage::engine::StorageEngine;

/// The in-memory steps an edge unit applied and has not committed.
pub(super) struct MemorySteps<'d, 'a, S: StorageEngine> {
    db: &'d NodeDbLite<S>,
    collection: &'d str,
    unit: Option<CrdtUnit>,
    csr_changes: Vec<CsrChange<'a>>,
}

impl<'d, 'a, S: StorageEngine> MemorySteps<'d, 'a, S> {
    /// Own the CSR pass `csr_changes` of `collection`.
    pub(super) fn new(
        db: &'d NodeDbLite<S>,
        collection: &'d str,
        csr_changes: Vec<CsrChange<'a>>,
    ) -> Self {
        Self {
            db,
            collection,
            unit: None,
            csr_changes,
        }
    }

    /// Own the CRDT unit applied after the CSR pass.
    pub(super) fn set_unit(&mut self, unit: CrdtUnit) {
        self.unit = Some(unit);
    }

    /// Keep every step. Nothing is reverted.
    pub(super) fn commit(mut self) {
        self.unit = None;
        self.csr_changes.clear();
    }

    /// Revert the CRDT unit, when one applied, then the CSR pass, and
    /// return `error`.
    ///
    /// A revert that fails returns a storage error that names `error` and
    /// every revert error. The rows or edges it names keep the unit's write.
    pub(super) fn revert(mut self, error: LiteError) -> LiteError {
        self.revert_now(error)
    }

    fn revert_now(&mut self, error: LiteError) -> LiteError {
        let mut revert_errors: Vec<String> = Vec::new();
        if let Some(unit) = self.unit.take()
            && let Err(e) = self.db.crdt.lock_or_recover().revert_unit(unit)
        {
            revert_errors.push(e.to_string());
        }
        let csr_changes = std::mem::take(&mut self.csr_changes);
        if !csr_changes.is_empty() {
            let csr_reverted = match self.db.csr.lock_or_recover().get_mut(self.collection) {
                Some(csr) => revert_csr_pass(csr, csr_changes),
                None => Ok(()),
            };
            if let Err(e) = csr_reverted {
                revert_errors.push(e.to_string());
            }
        }
        if revert_errors.is_empty() {
            return error;
        }
        LiteError::Storage {
            detail: format!("{error}; {}", revert_errors.join("; ")),
        }
    }
}

impl<S: StorageEngine> Drop for MemorySteps<'_, '_, S> {
    fn drop(&mut self) {
        if self.unit.is_none() && self.csr_changes.is_empty() {
            return;
        }
        let cancelled = LiteError::Storage {
            detail: format!(
                "an edge unit on graph collection '{}' was dropped before it committed",
                self.collection
            ),
        };
        let reverted = self.revert_now(cancelled);
        tracing::warn!(error = %reverted, "reverted the in-memory steps of a dropped edge unit");
    }
}
