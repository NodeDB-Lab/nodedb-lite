// SPDX-License-Identifier: Apache-2.0

//! CSR steps remain owned through durable source publication.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use nodedb_mem::{ReservationToken, ScopedMemory};

use crate::engine::fts::FtsState;
use crate::engine::graph::csr_unit::{CsrChange, CsrPassError, revert_csr_pass};
use crate::engine::graph::index::CsrIndex;
use crate::error::LiteError;
use crate::nodedb::LockExt;
use crate::query::document_ops::source_commit::SourceCommitFinalizer;

use super::gate::EdgeWriteGuard;

/// Changed CSR entries and their admission remain owned until the commit resolves.
pub(super) struct MemorySteps {
    csr: Arc<Mutex<HashMap<String, CsrIndex>>>,
    fts: Arc<FtsState>,
    _gates: Vec<EdgeWriteGuard>,
    memory: ScopedMemory,
    reservations: Vec<ReservationToken>,
    csr_passes: Vec<(String, Vec<CsrChange<'static>>)>,
}

impl MemorySteps {
    pub(super) fn new(
        csr: Arc<Mutex<HashMap<String, CsrIndex>>>,
        fts: Arc<FtsState>,
        gates: Vec<EdgeWriteGuard>,
        memory: ScopedMemory,
    ) -> Self {
        Self {
            csr,
            fts,
            _gates: gates,
            memory,
            reservations: Vec::new(),
            csr_passes: Vec::new(),
        }
    }

    pub(super) fn reserve_pass(
        &mut self,
        collection: &str,
        edges: &[(&str, &str, &str)],
    ) -> Result<(), LiteError> {
        let bytes = edges
            .iter()
            .fold(collection.len(), |bytes, (src, label, dst)| {
                bytes
                    .saturating_add(src.len())
                    .saturating_add(label.len())
                    .saturating_add(dst.len())
                    .saturating_add(std::mem::size_of::<CsrChange<'static>>())
            });
        let reservation = self.memory.reserve(bytes).map_err(|error| LiteError::Backpressure {
            detail: format!("preparing graph undo identifiers needs {bytes} bytes: {error}. Increase the graph memory budget"),
        })?;
        self.reservations.push(reservation);
        Ok(())
    }

    pub(super) fn push_csr(&mut self, collection: &str, changes: Vec<CsrChange<'_>>) {
        if !changes.is_empty() {
            self.csr_passes.push((
                collection.to_owned(),
                changes.into_iter().map(CsrChange::into_owned).collect(),
            ));
        }
    }

    pub(super) fn revert_csr(self, error: CsrPassError) -> LiteError {
        let error = match error.recovery_error {
            None => *error.cause,
            Some(recovery) => {
                let detail = format!("{}; {recovery}", error.cause);
                self.fts.commits.fence(detail.clone());
                LiteError::Storage { detail }
            }
        };
        self.revert(error)
    }

    pub(super) fn revert(mut self, error: LiteError) -> LiteError {
        self.revert_now(error)
    }

    fn revert_now(&mut self, error: LiteError) -> LiteError {
        let mut revert_errors = Vec::new();
        let passes = std::mem::take(&mut self.csr_passes);
        let mut csr_map = self.csr.lock_or_recover();
        for (collection, changes) in passes.into_iter().rev() {
            if let Some(csr) = csr_map.get_mut(&collection)
                && let Err(error) = revert_csr_pass(csr, changes)
            {
                revert_errors.push(error.to_string());
            }
        }
        if revert_errors.is_empty() {
            return error;
        }
        let detail = format!("{error}; {}", revert_errors.join("; "));
        self.fts.commits.fence(detail.clone());
        LiteError::Storage { detail }
    }
}

impl SourceCommitFinalizer for MemorySteps {
    fn commit(mut self: Box<Self>) {
        self.csr_passes.clear();
    }

    fn abandon(mut self: Box<Self>) {
        self.csr_passes.clear();
    }

    fn abort(mut self: Box<Self>, error: LiteError) -> LiteError {
        self.revert_now(error)
    }
}

impl Drop for MemorySteps {
    fn drop(&mut self) {
        if self.csr_passes.is_empty() {
            return;
        }
        let error = self.revert_now(LiteError::Storage {
            detail: "an edge unit was dropped before durable handoff".into(),
        });
        tracing::warn!(%error, "reverted the CSR steps of a dropped edge unit");
    }
}
