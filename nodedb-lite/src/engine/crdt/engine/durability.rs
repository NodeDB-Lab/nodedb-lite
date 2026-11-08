// SPDX-License-Identifier: BUSL-1.1

//! Capture native prerequisites and changed outbox entries without reading the clean backlog.

use std::collections::BTreeSet;
use std::sync::{Arc, Mutex};

use nodedb_mem::ReservationToken;

use super::bound::BoundPreparedCrdtCommit;
use super::checkpoint::CrdtWrite;
use super::types::CrdtEngine;
use crate::error::LiteError;
use crate::nodedb::LockExt;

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

    /// Retire only captured native and queue revisions after the atomic batch commits.
    pub(crate) fn publish(self) {
        let mut engine = self.owner.lock_or_recover();
        engine.mark_persisted(self.state_writes.iter().map(CrdtWrite::persisted));
        engine.mark_pending_deltas_persisted(self.queue_revisions);
        engine.mark_pending_retirements_persisted(self.retirement_revisions);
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
        let mut candidates = BTreeSet::new();
        for unit in units {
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
        let memory = &first.prepared().unit().memory;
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
            .filter(|(collection, state)| {
                !candidates.contains(collection.as_str())
                    && self.flushed_versions.get(collection.as_str())
                        != Some(&state.oplog_version_vector())
            })
            .fold(0usize, |bytes, (_, state)| {
                bytes.saturating_add(state.estimated_memory_bytes())
            });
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
        for (collection, state) in &self.states {
            if !candidates.contains(collection.as_str())
                && let Some(write) = self.plan_collection_state(collection, state)?
            {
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
            bytes.saturating_add(write.bytes.len())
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
            owner: first.owner(),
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
