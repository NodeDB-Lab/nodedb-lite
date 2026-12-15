// SPDX-License-Identifier: BUSL-1.1

//! Dropping one collection's local document, for a resync from Origin.

use std::sync::Arc;

use nodedb_crdt::CrdtState;

use super::cell::CrdtCell;
use super::local_store::LocalCollectionState;
use super::types::CrdtEngine;
use crate::error::LiteError;

/// What [`CrdtEngine::forget_collection`] dropped.
#[derive(Debug, Default)]
pub struct ForgottenCollection {
    /// Rows the dropped document held.
    pub doc_ids: Vec<String>,
    /// Mutation ids of the dropped pending deltas.
    pub mutation_ids: Vec<u64>,
}

impl CrdtEngine {
    /// Replace `collection`'s document with an empty one, and drop its
    /// pending deltas. Queues no delta.
    ///
    /// The next flush writes the empty document as a fresh base and deletes
    /// the updates stored on top of the old one. It also deletes the stored
    /// form of each dropped pending delta. So a restore after that flush
    /// never brings the old rows or deltas back.
    ///
    /// The index entries and live ids of the old rows go with the document.
    pub fn forget_collection(
        &mut self,
        collection: &str,
    ) -> Result<ForgottenCollection, LiteError> {
        self.check_preparation_lease(collection)?;
        // Built first, so a failure leaves the engine unchanged.
        let fresh =
            if self.states.contains_key(collection) && !self.local_only {
                let peer_id = Self::local_only_peer_id(self.peer_id, collection);
                Some(CrdtState::new(peer_id).map_err(|e| {
                    LiteError::crdt(&format!("empty document for '{collection}'"), e)
                })?)
            } else {
                None
            };
        let fresh_sync = if self.sync_states.contains_key(collection) {
            Some(
                CrdtState::new(Self::collection_peer_id(self.peer_id, collection)).map_err(
                    |e| LiteError::crdt(&format!("empty sync document for '{collection}'"), e),
                )?,
            )
        } else {
            None
        };

        let mut forgotten = ForgottenCollection::default();
        let mut removed_bytes = 0usize;
        self.pending_deltas.retain(|delta| {
            if delta.collection == collection {
                forgotten.mutation_ids.push(delta.mutation_id);
                removed_bytes = removed_bytes.saturating_add(delta.delta_bytes.len());
                false
            } else {
                true
            }
        });
        self.pending_delta_bytes = self.pending_delta_bytes.saturating_sub(removed_bytes);
        self.mark_deltas_retired(forgotten.mutation_ids.iter().copied());
        self.acked_versions.remove(collection);

        if let Some(fresh_sync) = fresh_sync {
            self.sync_states
                .insert(collection.to_string(), Arc::new(CrdtCell::new(fresh_sync)));
            self.clear_sync_persistence_marks(Some(collection));
        }
        if let Some(fresh) = fresh {
            if let Some(old) = self
                .states
                .insert(collection.to_string(), Arc::new(CrdtCell::new(fresh)))
            {
                forgotten.doc_ids = old.row_ids(collection);
            }
            // No persisted frontier: the next flush writes a fresh base and
            // deletes the updates of the old one.
            self.flushed_versions.remove(collection);
            // A write planned against the old document is stale.
            self.advance_state_epoch(collection);
            let reconciled = self.reconcile_live_collection(collection);
            self.sync_published();
            self.bump_structural_epoch(collection);
            reconciled?;
        } else if self.local_only && self.states.contains_key(collection) {
            if let Some(old) = self.states.insert(
                collection.to_string(),
                Arc::new(CrdtCell::new_local(Arc::new(
                    LocalCollectionState::default(),
                ))),
            ) {
                forgotten.doc_ids = old.row_ids(collection);
            }
            self.flushed_versions.remove(collection);
            self.advance_state_epoch(collection);
            let reconciled = self.reconcile_live_collection(collection);
            self.sync_published();
            self.bump_structural_epoch(collection);
            reconciled?;
        }
        Ok(forgotten)
    }
}

#[cfg(test)]
mod tests {
    use loro::LoroValue;

    use super::*;

    #[test]
    fn forgetting_drops_rows_and_deltas_of_one_collection_only() {
        let mut engine = CrdtEngine::new(3).expect("engine");
        let kept = engine
            .upsert("users", "u1", &[("n", LoroValue::I64(1))])
            .expect("u1");
        engine
            .upsert("orders", "o1", &[("n", LoroValue::I64(2))])
            .expect("o1");
        engine
            .upsert("orders", "o2", &[("n", LoroValue::I64(3))])
            .expect("o2");

        let forgotten = engine.forget_collection("orders").expect("forget");
        assert_eq!(forgotten.mutation_ids.len(), 2);
        let mut ids = forgotten.doc_ids.clone();
        ids.sort();
        assert_eq!(ids, vec!["o1".to_string(), "o2".to_string()]);

        assert!(!engine.exists("orders", "o1"));
        assert!(engine.list_ids("orders").is_empty());
        assert!(engine.exists("users", "u1"));
        let pending: Vec<u64> = engine
            .pending_deltas()
            .iter()
            .map(|d| d.mutation_id)
            .collect();
        assert_eq!(pending, vec![kept]);

        let plan = engine.plan_persistence().expect("plan");
        let orders = plan
            .iter()
            .find(|w| w.collection == "orders")
            .expect("the empty document is written");
        assert!(
            matches!(orders.kind, super::super::CrdtWriteKind::Checkpoint { .. }),
            "the empty document is a fresh base"
        );
    }

    #[test]
    fn a_new_write_after_forgetting_lands_in_the_empty_document() {
        let mut engine = CrdtEngine::new(3).expect("engine");
        engine
            .upsert("orders", "o1", &[("n", LoroValue::I64(1))])
            .expect("o1");
        engine.forget_collection("orders").expect("forget");
        engine
            .upsert("orders", "o9", &[("n", LoroValue::I64(9))])
            .expect("o9");
        assert_eq!(engine.list_ids("orders"), vec!["o9".to_string()]);
        assert_eq!(engine.pending_deltas().len(), 1);
    }

    #[test]
    fn forgetting_an_absent_collection_changes_nothing() {
        let mut engine = CrdtEngine::new(3).expect("engine");
        let forgotten = engine.forget_collection("none").expect("forget");
        assert!(forgotten.doc_ids.is_empty() && forgotten.mutation_ids.is_empty());
        assert!(engine.collection_names().iter().all(|c| c != "none"));
    }
}
