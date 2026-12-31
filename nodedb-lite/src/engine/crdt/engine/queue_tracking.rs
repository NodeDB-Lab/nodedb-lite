// SPDX-License-Identifier: BUSL-1.1

//! Revision-aware outbox retirements and the exact current queue maximum.

use super::types::{CrdtEngine, PendingDelta};

impl CrdtEngine {
    pub(crate) fn pending_max_mutation_id(&self) -> u64 {
        self.pending_max_mutation_id
    }

    pub(crate) fn has_pending_retirements(&self) -> bool {
        !self.retired_deltas.is_empty()
    }

    pub(crate) fn pending_retirements(&self) -> impl Iterator<Item = (u64, u64)> + '_ {
        self.retired_deltas
            .iter()
            .map(|(&id, &revision)| (id, revision))
    }

    pub(crate) fn mark_pending_retirements_persisted(
        &mut self,
        written: impl IntoIterator<Item = (u64, u64)>,
    ) {
        for (id, revision) in written {
            if self.retired_deltas.get(&id) == Some(&revision) {
                self.retired_deltas.remove(&id);
            }
        }
    }

    pub(in crate::engine::crdt) fn remove_pending_at(&mut self, position: usize) -> PendingDelta {
        let delta = self.pending_deltas.remove(position);
        self.pending_delta_bytes = self
            .pending_delta_bytes
            .saturating_sub(delta.delta_bytes.len());
        self.mark_deltas_retired([delta.mutation_id]);
        if !self
            .pending_deltas
            .iter()
            .any(|d| d.collection == delta.collection && d.document_id == delta.document_id)
        {
            self.pending_remote_bases
                .remove(&(delta.collection.clone(), delta.document_id.clone()));
        }
        delta
    }

    pub(super) fn mark_deltas_retired(&mut self, ids: impl IntoIterator<Item = u64>) {
        let mut removed_max = false;
        for id in ids {
            removed_max |= id == self.pending_max_mutation_id;
            self.unpersisted_deltas.remove(&id);
            self.delta_revision += 1;
            self.retired_deltas.insert(id, self.delta_revision);
        }
        if removed_max {
            self.pending_max_mutation_id = self
                .pending_deltas
                .iter()
                .map(|delta| delta.mutation_id)
                .max()
                .unwrap_or(0);
        }
    }
}

#[cfg(test)]
#[path = "queue_tracking_tests.rs"]
mod tests;
