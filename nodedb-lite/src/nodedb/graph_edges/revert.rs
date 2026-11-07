// SPDX-License-Identifier: Apache-2.0

//! The undo of an edge unit's in-memory steps after a later step fails.

use crate::engine::crdt::engine::CrdtUnit;
use crate::engine::graph::csr_unit::{CsrChange, revert_csr_pass};
use crate::error::LiteError;
use crate::nodedb::{LockExt, NodeDbLite};
use crate::storage::engine::StorageEngine;

/// Revert the CRDT unit, when one applied, then the CSR pass, and return
/// `error`.
///
/// A revert that fails returns a storage error that names `error` and
/// every revert error. The rows or edges it names keep the unit's write.
pub(super) fn revert_memory_steps<S: StorageEngine>(
    db: &NodeDbLite<S>,
    collection: &str,
    unit: Option<CrdtUnit>,
    csr_changes: Vec<CsrChange<'_>>,
    error: LiteError,
) -> LiteError {
    let mut revert_errors: Vec<String> = Vec::new();
    if let Some(unit) = unit
        && let Err(e) = db.crdt.lock_or_recover().revert_unit(unit)
    {
        revert_errors.push(e.to_string());
    }
    let csr_reverted = match db.csr.lock_or_recover().get_mut(collection) {
        Some(csr) => revert_csr_pass(csr, csr_changes),
        None => Ok(()),
    };
    if let Err(e) = csr_reverted {
        revert_errors.push(e.to_string());
    }
    if revert_errors.is_empty() {
        return error;
    }
    LiteError::Storage {
        detail: format!("{error}; {}", revert_errors.join("; ")),
    }
}
