// SPDX-License-Identifier: BUSL-1.1

//! Capture native prerequisites and changed outbox entries without reading the clean backlog.

use std::collections::BTreeSet;
use std::sync::{Arc, Mutex, MutexGuard};

use nodedb_mem::{EngineId, ReservationToken, ScopedMemory};

use super::bound::BoundPreparedCrdtCommit;
use super::cell::CrdtCell;
use super::checkpoint::CrdtWrite;
use super::types::CrdtEngine;
use crate::error::LiteError;
use crate::nodedb::LockExt;
use crate::storage::publish_hook::CommitId;
use crate::storage::publish_notes::PublishNotes;

/// Existing-format queue and unrelated native state captured under one engine lock.
#[must_use]
pub(crate) struct PreparedCrdtDurability {
    owner: Arc<Mutex<CrdtEngine>>,
    prerequisite_collections: Vec<String>,
    state_writes: Vec<CrdtWrite>,
    serialized_pending: Vec<(Vec<u8>, Vec<u8>)>,
    max_mutation_id: u64,
    retired_keys: Vec<Vec<u8>>,
    retirement_revisions: Vec<(u64, u64)>,
    queue_revisions: Vec<(u64, u64)>,
    _reservations: Vec<ReservationToken>,
}

impl PreparedCrdtDurability {
    pub(crate) fn prerequisite_collections(&self) -> &[String] {
        &self.prerequisite_collections
    }

    pub(crate) fn state_writes(&self) -> &[CrdtWrite] {
        &self.state_writes
    }

    pub(crate) fn serialized_pending(&self) -> &[(Vec<u8>, Vec<u8>)] {
        &self.serialized_pending
    }

    pub(crate) fn max_mutation_id(&self) -> u64 {
        self.max_mutation_id
    }

    pub(crate) fn retired_pending_keys(&self) -> &[Vec<u8>] {
        &self.retired_keys
    }

    /// Stage work that stays invisible until [`Self::expose`]. The reader gate is free.
    pub(crate) fn apply(&mut self, _commit: CommitId) {}

    /// Retire only captured native and queue revisions after the atomic batch commits.
    ///
    /// The storage reader gate is held for write. The captured payloads and
    /// reservations drop with the notes.
    pub(crate) fn expose(self, _commit: CommitId) -> PublishNotes {
        let Self {
            owner,
            prerequisite_collections,
            state_writes,
            serialized_pending,
            max_mutation_id: _,
            retired_keys,
            retirement_revisions,
            queue_revisions,
            _reservations: reservations,
        } = self;
        {
            let mut engine = owner.lock_or_recover();
            engine.mark_persisted(state_writes.iter().map(CrdtWrite::persisted));
            engine.mark_pending_deltas_persisted(queue_revisions);
            engine.mark_pending_retirements_persisted(retirement_revisions);
        }
        let mut notes = PublishNotes::new();
        notes.defer_drop((
            prerequisite_collections,
            state_writes,
            serialized_pending,
            retired_keys,
            reservations,
        ));
        notes
    }
}

impl CrdtEngine {
    /// Capture prerequisites once after every collection candidate is frozen and bound.
    /// Hold this engine lock while staging dependent document and sparse indexes too.
    pub(crate) fn plan_prepared_durability(
        &self,
        units: &[BoundPreparedCrdtCommit],
    ) -> Result<Option<PreparedCrdtDurability>, LiteError> {
        let Some(first) = units.first() else {
            return Ok(None);
        };
        self.plan_source_durability(first.owner(), units, None)
    }

    /// Hold the actual source owner while capturing native and dependent index prerequisites.
    /// Retain the returned guard through index staging, then drop it before storage awaits.
    /// Non-native sources provide the owning query engine's explicit CRDT memory scope.
    pub(crate) fn lock_source_durability<'a>(
        owner: &'a Arc<Mutex<Self>>,
        units: &[BoundPreparedCrdtCommit],
        fallback: Option<&ScopedMemory>,
    ) -> Result<(MutexGuard<'a, Self>, Option<PreparedCrdtDurability>), LiteError> {
        let engine = owner.lock_or_recover();
        if let Some(first) = units.first()
            && !Arc::ptr_eq(owner, &first.owner())
        {
            return Err(LiteError::BadRequest {
                detail: "CRDT source candidates belong to another owner. Use their bound engine"
                    .into(),
            });
        }
        let durability = match fallback {
            Some(memory) => {
                engine.plan_source_durability(Arc::clone(owner), units, Some(memory))?
            }
            None => engine.plan_prepared_durability(units)?,
        };
        Ok((engine, durability))
    }

    fn plan_source_durability(
        &self,
        owner: Arc<Mutex<Self>>,
        units: &[BoundPreparedCrdtCommit],
        fallback: Option<&ScopedMemory>,
    ) -> Result<Option<PreparedCrdtDurability>, LiteError> {
        if let Some(memory) = fallback {
            if memory.engine() != EngineId::Crdt {
                return Err(LiteError::BadRequest {
                    detail: format!(
                        "CRDT source prerequisites received {:?} memory. Pass CRDT-scoped memory",
                        memory.engine(),
                    ),
                });
            }
            if let Some(first) = units.first() {
                let prepared_memory = &first.prepared().unit().memory;
                if !Arc::ptr_eq(memory.governor(), prepared_memory.governor())
                    || memory.database_id() != prepared_memory.database_id()
                    || memory.tenant_id() != prepared_memory.tenant_id()
                {
                    return Err(LiteError::BadRequest {
                        detail: "CRDT prerequisite memory differs from its native candidate scope. Pass the preparing scope".into(),
                    });
                }
            }
        }
        let Some(memory) = units
            .first()
            .map(|first| &first.prepared().unit().memory)
            .or(fallback)
        else {
            return Ok(None);
        };
        let mut candidates = BTreeSet::new();
        for unit in units {
            if !Arc::ptr_eq(&owner, &unit.owner()) {
                return Err(LiteError::BadRequest {
                    detail: format!(
                        "CRDT candidate '{}' belongs to another source owner. Use its bound engine",
                        unit.prepared().unit().collection(),
                    ),
                });
            }
            self.check_unit_owner(unit.prepared().unit())?;
            if !candidates.insert(unit.prepared().unit().collection()) {
                return Err(LiteError::BadRequest {
                    detail: format!(
                        "CRDT collection '{}' has multiple durable candidates. Reuse one candidate per collection",
                        unit.prepared().unit().collection()
                    ),
                });
            }
        }
        let pending_bytes = self
            .pending_deltas_needing_write()
            .map(|(delta, _)| delta)
            .chain(
                units
                    .iter()
                    .flat_map(|unit| unit.prepared().unit().pending_deltas()),
            )
            .fold(0usize, |bytes, delta| {
                bytes
                    .saturating_add(delta.delta_bytes.len())
                    .saturating_add(delta.collection.len())
                    .saturating_add(delta.document_id.len())
                    .saturating_add(256)
            });
        let native_bytes = self
            .states
            .iter()
            .filter_map(|(collection, cell)| {
                if candidates.contains(collection.as_str()) {
                    return None;
                }
                match cell.as_ref() {
                    CrdtCell::Local(local) => {
                        let dirty = self.local_dirty.get(collection);
                        let needs = !self.local_marked.contains(collection)
                            || dirty.is_some_and(|d| !d.is_empty());
                        if !needs {
                            return None;
                        }
                        let row_bytes = dirty.map_or(0, |d| {
                            local.rows_byte_estimate(d.keys().map(String::as_str))
                        });
                        Some(row_bytes.saturating_add(256))
                    }
                    CrdtCell::Crdt(state_mutex) => {
                        let state = state_mutex.lock_or_recover();
                        let needs = match self.sync_states.get(collection) {
                            Some(sync) => sync
                                .try_with_state("plan_durability", |sync_state| {
                                    self.collection_needs_write(
                                        collection,
                                        &state,
                                        Some(sync_state),
                                    )
                                })
                                .unwrap_or(false),
                            None => self.collection_needs_write(collection, &state, None),
                        };
                        if !needs {
                            return None;
                        }
                        let sync_bytes = self
                            .sync_states
                            .get(collection)
                            .map_or(0, |s| s.estimated_memory_bytes());
                        Some(state.estimated_memory_bytes().saturating_add(sync_bytes))
                    }
                }
            })
            .fold(0usize, usize::saturating_add);
        let retirement_bytes = self.retired_deltas.len().saturating_mul(128);
        let estimate = pending_bytes
            .saturating_mul(2)
            .saturating_add(native_bytes)
            .saturating_add(retirement_bytes);
        let reservation = memory.reserve(estimate).map_err(|error| LiteError::Backpressure {
            detail: format!(
                "capturing shared CRDT durability needs approximately {estimate} bytes: {error}. Increase the CRDT memory budget"
            ),
        })?;
        let mut state_writes = Vec::new();
        for (collection, cell) in &self.states {
            if candidates.contains(collection.as_str()) {
                continue;
            }
            let write = match cell.as_ref() {
                CrdtCell::Local(local) => self.plan_local_rows_from_state(collection, local)?,
                CrdtCell::Crdt(state_mutex) => {
                    let state = state_mutex.lock_or_recover();
                    match self.sync_states.get(collection) {
                        Some(sync) => sync.try_with_state("plan_durability", |sync_state| {
                            self.plan_collection_state(collection, &state, Some(sync_state))
                        })??,
                        None => self.plan_collection_state(collection, &state, None)?,
                    }
                }
            };
            if let Some(write) = write {
                state_writes.push(write);
            }
        }
        let prerequisite_collections = state_writes
            .iter()
            .map(|write| write.collection.clone())
            .collect();
        let mut serialized_pending = Vec::new();
        let mut queue_revisions = Vec::new();
        for (delta, revision) in self.pending_deltas_needing_write() {
            serialized_pending.push((
                Self::delta_storage_key(delta.mutation_id),
                Self::serialize_delta(delta)?,
            ));
            queue_revisions.push((delta.mutation_id, revision));
        }
        for unit in units {
            for delta in unit.prepared().unit().pending_deltas() {
                serialized_pending.push((
                    Self::delta_storage_key(delta.mutation_id),
                    Self::serialize_delta(delta)?,
                ));
            }
        }
        let max_mutation_id = units
            .iter()
            .flat_map(|unit| unit.prepared().unit().pending_deltas())
            .fold(self.pending_max_mutation_id(), |maximum, delta| {
                maximum.max(delta.mutation_id)
            });
        let retirement_revisions: Vec<_> = self.pending_retirements().collect();
        let retired_keys: Vec<_> = retirement_revisions
            .iter()
            .map(|(id, _)| Self::delta_storage_key(*id))
            .collect();
        let actual = state_writes.iter().fold(0usize, |bytes, write| {
            bytes.saturating_add(write.payload_len())
        });
        let actual = retired_keys
            .iter()
            .fold(actual, |bytes, key| bytes.saturating_add(key.len()));
        let actual = serialized_pending
            .iter()
            .fold(actual, |bytes, (key, value)| {
                bytes.saturating_add(key.len()).saturating_add(value.len())
            });
        let mut reservations = vec![reservation];
        if actual > estimate {
            reservations.push(memory.reserve(actual - estimate).map_err(|error| LiteError::Backpressure {
                detail: format!("capturing encoded CRDT durability: {error}. Increase the CRDT memory budget"),
            })?);
        }
        Ok(Some(PreparedCrdtDurability {
            owner,
            prerequisite_collections,
            state_writes,
            serialized_pending,
            max_mutation_id,
            retired_keys,
            retirement_revisions,
            queue_revisions,
            _reservations: reservations,
        }))
    }
}

#[cfg(test)]
#[path = "durability_tests.rs"]
mod tests;
