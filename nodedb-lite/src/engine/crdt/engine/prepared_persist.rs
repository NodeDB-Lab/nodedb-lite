// SPDX-License-Identifier: BUSL-1.1

//! Freeze native collection payloads before durable storage, then publish owned state.

use std::sync::Arc;

use super::bound::PublishedCrdtLease;
use super::cell::CrdtCell;
use super::checkpoint::CrdtWrite;
use super::prepared::{PreparedBacking, PreparedCrdtUnit};
use super::types::CrdtEngine;
use crate::error::LiteError;
use crate::storage::publish_notes::PublishNotes;

/// A frozen native candidate with its private queue revisions.
#[must_use]
pub struct PreparedCrdtCommit {
    unit: PreparedCrdtUnit,
    state_write: Option<CrdtWrite>,
    new_revisions: Vec<(u64, u64)>,
}

impl PreparedCrdtCommit {
    /// Read the frozen candidate for derived publication preparation.
    pub fn unit(&self) -> &PreparedCrdtUnit {
        &self.unit
    }

    /// Existing checkpoint format payload and receipt metadata.
    pub fn state_write(&self) -> Option<&CrdtWrite> {
        self.state_write.as_ref()
    }
}

impl CrdtEngine {
    pub(super) fn check_unit_owner(&self, unit: &PreparedCrdtUnit) -> Result<(), LiteError> {
        if self
            .preparation_leases
            .get(&unit.collection)
            .is_some_and(|lease| lease.ptr_eq(&Arc::downgrade(&unit.lease)))
        {
            return Ok(());
        }
        Err(LiteError::BadRequest {
            detail: format!(
                "CRDT candidate '{}' belongs to another engine. Use its preparing engine",
                unit.collection
            ),
        })
    }

    /// Freeze a candidate using current native persistence bookkeeping.
    /// The caller holds storage admission through durable storage and publication.
    pub fn plan_prepared_persistence(
        &mut self,
        mut unit: PreparedCrdtUnit,
    ) -> Result<PreparedCrdtCommit, LiteError> {
        self.check_unit_owner(&unit)?;
        unit.check_valid()?;
        let state_write = match &unit.backing {
            PreparedBacking::Local(local) => {
                self.plan_local_prepared_rows(&unit.collection, local)?
            }
            PreparedBacking::Crdt {
                state, sync_state, ..
            } => {
                if self.local_only {
                    self.plan_collection_rows(
                        &unit.collection,
                        state,
                        unit.rows.keys().map(String::as_str),
                    )?
                } else {
                    match sync_state.as_ref() {
                        Some(sync) => {
                            self.plan_collection_state(&unit.collection, state, Some(sync))?
                        }
                        None => match self.sync_states.get(&unit.collection) {
                            Some(sync_cell) => {
                                sync_cell.try_with_state("plan_persistence", |sync| {
                                    self.plan_collection_state(&unit.collection, state, Some(sync))
                                })??
                            }
                            None => self.plan_collection_state(&unit.collection, state, None)?,
                        },
                    }
                }
            }
        };
        if let Some(write) = &state_write {
            unit.reserve(write.payload_len())?;
        }
        let mut new_revisions = Vec::new();
        if unit.sync_enabled() {
            for delta in &unit.pending {
                self.delta_revision += 1;
                new_revisions.push((delta.mutation_id, self.delta_revision));
            }
        }
        Ok(PreparedCrdtCommit {
            unit,
            state_write,
            new_revisions,
        })
    }

    /// Publish after the complete atomic batch commits. No fallible work runs here.
    /// The replaced state and the candidate's remaining parts drop here.
    #[cfg(test)]
    pub(super) fn publish_unit(&mut self, commit: PreparedCrdtCommit) -> PublishedCrdtLease {
        let mut notes = PublishNotes::new();
        let lease = self.publish_unit_into(commit, &mut notes);
        notes.handle();
        lease
    }

    /// [`Self::publish_unit`] under the storage reader gate. The replaced
    /// state and the candidate's remaining parts drop with `notes`.
    pub(super) fn publish_unit_into(
        &mut self,
        commit: PreparedCrdtCommit,
        notes: &mut PublishNotes,
    ) -> PublishedCrdtLease {
        let PreparedCrdtCommit {
            unit,
            state_write,
            new_revisions,
        } = commit;
        let PreparedCrdtUnit {
            collection,
            backing,
            lease,
            memory,
            reservations,
            rows,
            touched_at,
            pending,
            live_id_changes,
            sync,
            emit_deltas,
            valid: _,
        } = unit;
        notes.defer_drop((memory, reservations, rows, touched_at));
        match backing {
            PreparedBacking::Local(local) => {
                let next_local = local.materialize();
                notes.defer_drop(self.states.insert(
                    collection.clone(),
                    Arc::new(CrdtCell::new_local(next_local)),
                ));
                notes.defer_drop(self.sync_states.remove(&collection));
                self.local_rebuilt_ops.remove(&collection);
            }
            PreparedBacking::Crdt {
                state,
                sync_state,
                fresh_ops,
            } => {
                notes.defer_drop(
                    self.states
                        .insert(collection.clone(), Arc::new(CrdtCell::new(state))),
                );
                if let Some(sync_state) = sync_state {
                    notes.defer_drop(
                        self.sync_states
                            .insert(collection.clone(), Arc::new(CrdtCell::new(sync_state))),
                    );
                }
                if let Some(ops) = fresh_ops {
                    self.local_rebuilt_ops.insert(collection.clone(), ops);
                }
            }
        }
        self.apply_live_id_changes(&collection, live_id_changes);
        if sync && emit_deltas {
            self.pending_max_mutation_id = new_revisions
                .iter()
                .fold(self.pending_max_mutation_id, |maximum, (id, _)| {
                    maximum.max(*id)
                });
            for delta in &pending {
                self.pending_delta_bytes = self
                    .pending_delta_bytes
                    .saturating_add(delta.delta_bytes.len());
            }
            self.pending_deltas.extend(pending);
            self.unpersisted_deltas
                .extend(new_revisions.iter().copied());
        }
        if let Some(write) = state_write {
            self.mark_persisted([write.persisted()]);
        }
        self.mark_pending_deltas_persisted(new_revisions);
        notes.defer_drop(self.swap_published());
        PublishedCrdtLease::new(lease)
    }
}
