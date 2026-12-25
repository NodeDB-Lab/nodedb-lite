// SPDX-License-Identifier: BUSL-1.1

//! Candidate reads and savepoint copies of a private native candidate.

use std::sync::Arc;

use loro::LoroValue;

use crate::error::LiteError;

use super::prepared::{PreparedBacking, PreparedCrdtUnit};

impl PreparedCrdtUnit {
    /// The candidate image of row `id`. `None` when the candidate never
    /// touched the row. `Some(None)` when the candidate deleted it.
    pub(crate) fn touched(&self, id: &str) -> Option<Option<&LoroValue>> {
        self.rows.get(id).map(Option::as_ref)
    }

    /// The candidate scan: every touched row in id order, with its final
    /// deep image. A deleted row carries `None`.
    pub(crate) fn touched_rows(&self) -> impl Iterator<Item = (&str, Option<&LoroValue>)> {
        self.rows
            .iter()
            .map(|(id, row)| (id.as_str(), row.as_ref()))
    }

    /// A private copy of this candidate for a savepoint.
    ///
    /// The copy shares this candidate's preparation lease, so the collection
    /// stays excluded while either copy lives. Only one copy ever publishes.
    /// Its memory is reserved before the native fork allocates.
    pub(crate) fn fork(&self) -> Result<Self, LiteError> {
        self.check_valid()?;
        let backing_bytes = match &self.backing {
            PreparedBacking::Crdt {
                state, sync_state, ..
            } => {
                let sync_bytes = sync_state
                    .as_ref()
                    .map_or(0, |s| s.estimated_memory_bytes());
                state
                    .estimated_memory_bytes()
                    .saturating_add(sync_bytes)
                    .max(1024)
            }
            PreparedBacking::Local(local) => local.staged_overhead_bytes().max(512),
        };
        let bytes = self.rows.keys().fold(backing_bytes, |bytes, id| {
            bytes
                .saturating_add(id.len())
                .saturating_add(super::live_ids::TREE_ENTRY_BYTES)
        });
        let bytes = self.pending.iter().fold(bytes, |bytes, delta| {
            bytes
                .saturating_add(delta.delta_bytes.len())
                .saturating_add(delta.document_id.len())
        });
        let reservation = self.memory.reserve(bytes).map_err(|error| LiteError::Backpressure {
            detail: format!(
                "a savepoint of CRDT collection '{}' needs approximately {bytes} bytes: {error}. \
                 Increase the CRDT memory budget",
                self.collection
            ),
        })?;
        let backing = match &self.backing {
            PreparedBacking::Crdt {
                state,
                sync_state,
                fresh_ops,
            } => {
                let state = state
                    .fork_for_write()
                    .map_err(|error| LiteError::crdt("savepoint candidate fork", error))?;
                let sync_state = match sync_state {
                    Some(sync) => Some(sync.fork_for_write().map_err(|error| {
                        LiteError::crdt("savepoint sync candidate fork", error)
                    })?),
                    None => None,
                };
                PreparedBacking::Crdt {
                    state,
                    sync_state,
                    fresh_ops: *fresh_ops,
                }
            }
            PreparedBacking::Local(local) => PreparedBacking::Local(local.fork()),
        };
        Ok(Self {
            collection: self.collection.clone(),
            backing,
            lease: Arc::clone(&self.lease),
            memory: self.memory.clone(),
            reservations: vec![reservation],
            rows: self.rows.clone(),
            touched_at: self.touched_at.clone(),
            pending: self.pending.clone(),
            live_id_changes: self.live_id_changes.clone(),
            sync: self.sync,
            emit_deltas: self.emit_deltas,
            valid: true,
        })
    }
}

#[cfg(test)]
mod tests {
    use crate::engine::crdt::CrdtEngine;
    use crate::engine::crdt::engine::CrdtUnitWrite;
    use crate::query::engine::{test_governor, test_scoped_memory};

    #[test]
    fn a_fork_keeps_its_rows_apart_from_the_candidate() {
        let mut crdt = CrdtEngine::new(7).expect("engine");
        let fields = [("n", loro::LoroValue::I64(1))];
        let mut unit = crdt
            .prepare_unit(
                "docs",
                &[("a", CrdtUnitWrite::Upsert(&fields))],
                true,
                test_scoped_memory(&test_governor(), nodedb_mem::EngineId::Crdt),
            )
            .expect("candidate");
        let saved = unit.fork().expect("fork");
        crdt.extend_prepared_unit(&mut unit, &[("a", CrdtUnitWrite::Delete)])
            .expect("delete");
        assert_eq!(unit.touched("a"), Some(None));
        assert!(matches!(saved.touched("a"), Some(Some(_))));
        assert_eq!(saved.touched("b"), None);
        assert_eq!(saved.touched_rows().count(), 1);
        drop(unit);
        let mut restored = saved.fork().expect("restore");
        crdt.extend_prepared_unit(&mut restored, &[("b", CrdtUnitWrite::Upsert(&fields))])
            .expect("restored candidate keeps the lease");
        assert_eq!(restored.touched_rows().count(), 2);
    }
}
