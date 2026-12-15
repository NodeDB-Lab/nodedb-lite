// SPDX-License-Identifier: BUSL-1.1

//! CRDT history compaction and retained memory accounting.

use std::collections::BTreeMap;
use std::sync::Arc;

use crate::error::LiteError;

use super::cell::CrdtCell;
use super::types::CrdtEngine;

impl CrdtEngine {
    /// Compact Loro history on every collection to prevent unbounded growth.
    ///
    /// Replaces each internal LoroDoc with a shallow snapshot. Historical
    /// operations are discarded. Current state is fully preserved.
    ///
    /// Local-only mode rebuilds each document from its current values
    /// instead, so deleted keys leave memory too.
    pub fn compact_history(&mut self) -> Result<(), LiteError> {
        if self.local_only {
            let collections = self.state_collections();
            self.rebuild_all_fresh()?;
            for collection in &collections {
                self.bump_structural_epoch(collection);
            }
            return Ok(());
        }
        self.check_all_preparation_leases()?;
        let mut next_states = BTreeMap::new();
        for (collection, cell) in &self.states {
            let mut forked = cell.fork_for_write().map_err(|e| {
                LiteError::crdt(&format!("history compaction for '{collection}'"), e)
            })?;
            forked.compact_history().map_err(|e| {
                LiteError::crdt(&format!("history compaction for '{collection}'"), e)
            })?;
            next_states.insert(collection.clone(), Arc::new(CrdtCell::new(forked)));
        }
        let mut next_sync_states = BTreeMap::new();
        for (collection, cell) in &self.sync_states {
            let mut forked = cell.fork_for_write().map_err(|e| {
                LiteError::crdt(&format!("sync history compaction for '{collection}'"), e)
            })?;
            forked.compact_history().map_err(|e| {
                LiteError::crdt(&format!("sync history compaction for '{collection}'"), e)
            })?;
            next_sync_states.insert(collection.clone(), Arc::new(CrdtCell::new(forked)));
        }
        // Compaction rewrites the document without advancing its frontier, so
        // neither the persisted base nor the updates on top of it describe the
        // document any more, and the discarded history means an update export
        // from the old frontier may not even be possible. Dropping both marks
        // forces a fresh checkpoint, which also deletes the stale updates —
        // `next_delta_seq` is deliberately kept, since it is the count of the
        // entries that checkpoint has to delete.
        //
        // Advancing the epoch is what keeps a flush that is committing right
        // now from putting the marks back: its writes were exported from the
        // document this call just replaced.
        let compacted: Vec<String> = next_states.keys().cloned().collect();
        self.states = next_states;
        self.sync_states = next_sync_states;
        self.flushed_versions.clear();
        self.checkpoint_bytes.clear();
        self.delta_bytes.clear();
        self.clear_sync_persistence_marks(None);
        for collection in &compacted {
            self.advance_state_epoch(collection);
        }
        self.sync_published();
        for collection in &compacted {
            self.bump_structural_epoch(collection);
        }
        Ok(())
    }

    /// Estimated memory usage includes retained live IDs, not a hard import ceiling.
    pub fn estimated_memory_bytes(&self) -> usize {
        let state_bytes: usize = self.states.values().fold(0usize, |bytes, state| {
            bytes.saturating_add(state.estimated_memory_bytes())
        });
        let sync_bytes: usize = self.sync_states.values().fold(0usize, |bytes, state| {
            bytes.saturating_add(state.estimated_memory_bytes())
        });
        state_bytes
            .saturating_add(sync_bytes)
            .saturating_add(self.pending_delta_bytes)
            .saturating_add(self.live_id_bytes)
            .saturating_add(self.retired_deltas.capacity().saturating_mul(32))
    }
}

#[cfg(test)]
mod tests {
    use super::CrdtEngine;
    use loro::LoroValue;

    #[test]
    fn compact_history_preserves_state() {
        let mut engine = CrdtEngine::new(1).unwrap();
        for i in 0..50 {
            engine
                .upsert(
                    "items",
                    &format!("i{i}"),
                    &[("val", LoroValue::I64(i as i64))],
                )
                .unwrap();
        }

        let mem_before = engine.estimated_memory_bytes();
        engine.compact_history().unwrap();

        // State should be preserved.
        assert!(engine.exists("items", "i0"));
        assert!(engine.exists("items", "i49"));

        // New operations should still work.
        engine
            .upsert("items", "i50", &[("val", LoroValue::I64(50))])
            .unwrap();
        assert!(engine.exists("items", "i50"));

        // Memory should be reduced (or at least not much larger).
        let mem_after = engine.estimated_memory_bytes();
        // History compaction should not increase memory significantly.
        assert!(
            mem_after <= mem_before * 2,
            "memory after compact ({mem_after}) should not be much larger than before ({mem_before})"
        );
    }

    #[test]
    fn memory_estimation() {
        let mut engine = CrdtEngine::new(1).unwrap();
        let before = engine.estimated_memory_bytes();

        for i in 0..100 {
            engine
                .upsert("big", &format!("k{i}"), &[("data", LoroValue::I64(i))])
                .unwrap();
        }

        let after = engine.estimated_memory_bytes();
        assert!(after > before);
    }

    #[test]
    fn pending_delta_bytes_matches_queue_sum_across_mutations_and_retirements() {
        let mut engine = CrdtEngine::new(1).unwrap();
        let exact_sum = |eng: &CrdtEngine| -> usize {
            eng.pending_deltas()
                .iter()
                .fold(0usize, |acc, d| acc.saturating_add(d.delta_bytes.len()))
        };

        let mid1 = engine
            .upsert("alpha", "a1", &[("x", LoroValue::I64(1))])
            .unwrap();
        let mid2 = engine
            .upsert("alpha", "a2", &[("x", LoroValue::I64(2))])
            .unwrap();
        let mid3 = engine
            .upsert("beta", "b1", &[("y", LoroValue::String("hello".into()))])
            .unwrap();
        assert_eq!(engine.pending_delta_bytes, exact_sum(&engine));
        assert!(engine.pending_delta_bytes > 0);

        engine.acknowledge(mid1);
        assert_eq!(engine.pending_delta_bytes, exact_sum(&engine));

        engine.drop_pending(mid2);
        assert_eq!(engine.pending_delta_bytes, exact_sum(&engine));

        let mid4 = engine
            .upsert("alpha", "a3", &[("x", LoroValue::I64(4))])
            .unwrap();
        assert_eq!(engine.pending_delta_bytes, exact_sum(&engine));

        let serialized = engine.serialize_pending_deltas().unwrap();
        let _ = (mid3, mid4);

        engine.forget_collection("alpha").unwrap();
        assert_eq!(engine.pending_delta_bytes, exact_sum(&engine));

        engine.clear_pending_deltas();
        assert_eq!(engine.pending_delta_bytes, 0);

        let mut restored = CrdtEngine::new(2).unwrap();
        restored.restore_pending_deltas(&serialized).unwrap();
        assert_eq!(restored.pending_delta_bytes, exact_sum(&restored));

        let entries: Vec<(Vec<u8>, Vec<u8>)> = restored
            .pending_deltas()
            .iter()
            .map(|d| {
                (
                    CrdtEngine::delta_storage_key(d.mutation_id),
                    CrdtEngine::serialize_delta(d).unwrap(),
                )
            })
            .collect();
        let mut restored_inc = CrdtEngine::new(3).unwrap();
        restored_inc
            .restore_pending_deltas_incremental(&entries, false)
            .unwrap();
        assert_eq!(restored_inc.pending_delta_bytes, exact_sum(&restored_inc));
    }
}
