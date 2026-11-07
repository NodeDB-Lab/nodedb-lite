// SPDX-License-Identifier: Apache-2.0

//! The undo of an edge unit's in-memory steps after a later step fails.
//!
//! [`MemorySteps`] owns every CSR pass and CRDT unit until the unit commits.
//! A unit that fails reverts them through it. A unit whose future is
//! dropped mid-await reverts them on drop, so a cancelled unit writes no
//! edge either. The unit holds its write gates until after the revert, so
//! the revert never meets a concurrent unit's write.

use std::collections::HashMap;
use std::sync::Mutex;

use crate::engine::crdt::CrdtEngine;
use crate::engine::crdt::engine::CrdtUnit;
use crate::engine::graph::csr_unit::{CsrChange, revert_csr_pass};
use crate::engine::graph::index::CsrIndex;
use crate::error::LiteError;
use crate::nodedb::LockExt;

/// The in-memory steps an edge unit applied and has not committed.
pub(super) struct MemorySteps<'h, 'a> {
    crdt: &'h Mutex<CrdtEngine>,
    csr: &'h Mutex<HashMap<String, CsrIndex>>,
    /// The collections the unit writes, named in a drop's warning.
    collections: Vec<&'a str>,
    units: Vec<CrdtUnit>,
    csr_passes: Vec<(&'a str, Vec<CsrChange<'a>>)>,
}

impl<'h, 'a> MemorySteps<'h, 'a> {
    /// Own nothing yet, for a unit that writes `collections`.
    pub(super) fn new(
        crdt: &'h Mutex<CrdtEngine>,
        csr: &'h Mutex<HashMap<String, CsrIndex>>,
        collections: Vec<&'a str>,
    ) -> Self {
        Self {
            crdt,
            csr,
            collections,
            units: Vec::new(),
            csr_passes: Vec::new(),
        }
    }

    /// Own the CSR pass `changes` applied to `collection`.
    pub(super) fn push_csr(&mut self, collection: &'a str, changes: Vec<CsrChange<'a>>) {
        if !changes.is_empty() {
            self.csr_passes.push((collection, changes));
        }
    }

    /// Own a CRDT unit applied after its collection's CSR pass.
    pub(super) fn push_unit(&mut self, unit: CrdtUnit) {
        self.units.push(unit);
    }

    /// Keep every step. Nothing is reverted.
    pub(super) fn commit(mut self) {
        self.units.clear();
        self.csr_passes.clear();
    }

    /// Revert every CRDT unit, then every CSR pass, last first, and return
    /// `error`.
    ///
    /// A revert that fails returns a storage error that names `error` and
    /// every revert error. The rows or edges it names keep the unit's write.
    pub(super) fn revert(mut self, error: LiteError) -> LiteError {
        self.revert_now(error)
    }

    fn revert_now(&mut self, error: LiteError) -> LiteError {
        let mut revert_errors: Vec<String> = Vec::new();
        let units = std::mem::take(&mut self.units);
        if !units.is_empty() {
            let mut crdt = self.crdt.lock_or_recover();
            for unit in units.into_iter().rev() {
                if let Err(e) = crdt.revert_unit(unit) {
                    revert_errors.push(e.to_string());
                }
            }
        }
        let csr_passes = std::mem::take(&mut self.csr_passes);
        if !csr_passes.is_empty() {
            let mut csr_map = self.csr.lock_or_recover();
            for (collection, changes) in csr_passes.into_iter().rev() {
                if let Some(csr) = csr_map.get_mut(collection)
                    && let Err(e) = revert_csr_pass(csr, changes)
                {
                    revert_errors.push(e.to_string());
                }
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

impl Drop for MemorySteps<'_, '_> {
    fn drop(&mut self) {
        if self.units.is_empty() && self.csr_passes.is_empty() {
            return;
        }
        let cancelled = LiteError::Storage {
            detail: format!(
                "an edge unit on graph collections {:?} was dropped before it committed",
                self.collections
            ),
        };
        let reverted = self.revert_now(cancelled);
        tracing::warn!(error = %reverted, "reverted the in-memory steps of a dropped edge unit");
    }
}
