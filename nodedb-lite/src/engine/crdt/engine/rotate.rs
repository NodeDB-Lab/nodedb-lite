// SPDX-License-Identifier: BUSL-1.1

//! Adopting a new base peer id across every collection.

use std::sync::Arc;
use std::sync::atomic::Ordering;

use crate::error::LiteError;

use super::cell::CrdtCell;
use super::types::{CrdtEngine, PendingDelta};

/// A pending row: its collection and its document id.
type RowRef<'a> = (&'a str, &'a str);

/// A delta's named valid interval: its start and its end.
type NamedBounds = (Option<i64>, Option<i64>);

impl CrdtEngine {
    /// Re-author every collection under `new_peer_id`.
    ///
    /// Origin refuses deltas whose Loro peer id belongs to another replica,
    /// and the CRDT merge discards writes that share a peer id with the
    /// replica that already owns it. Recovering therefore means more than
    /// changing which id future writes carry: every operation already in these
    /// documents is attributed to the refused id, so the documents themselves
    /// are rebuilt under the new identity (see `CrdtState::rekey`).
    ///
    /// All collections rotate together. A collection's Loro peer id is derived
    /// from this base id, so two replicas' derived ids collide exactly when
    /// their base ids do — a collision reported for one collection is a
    /// collision in all of them.
    ///
    /// The rebuilt state is unknown to Origin: its version vector shares
    /// nothing with the one Origin has seen. Every row is therefore queued for
    /// re-push and the acked-version watermarks are dropped, so the rotation
    /// resyncs the replica rather than resuming a stream Origin cannot follow.
    ///
    /// Either every collection rotates or none does. A partial rotation would
    /// leave some collections authoring under an id Origin refuses while
    /// others moved on, with no record of which is which.
    pub fn rotate_peer_id(&mut self, new_peer_id: u64) -> Result<(), LiteError> {
        self.check_all_preparation_leases()?;
        if new_peer_id == self.peer_id {
            return Err(LiteError::Storage {
                detail: "peer-id rotation was handed the id it is replacing".to_string(),
            });
        }

        let mut rotated = std::collections::BTreeMap::new();
        let mut rotated_sync = std::collections::BTreeMap::new();
        let mut pending = Vec::new();
        let mut live_ids = std::collections::BTreeMap::new();
        let mut live_id_bytes = 0usize;
        let mut live_id_collection_bytes = std::collections::HashMap::new();
        let mut next_mutation_id = self.next_mutation_id.load(Ordering::Relaxed);
        // The re-pushed delta of a row carries the interval its latest queued
        // write named. The queue is in write order, so a later entry wins.
        let named_valid_time: std::collections::HashMap<RowRef<'_>, NamedBounds> = self
            .pending_deltas
            .iter()
            .map(|delta| {
                (
                    (delta.collection.as_str(), delta.document_id.as_str()),
                    (delta.valid_from_ms, delta.valid_until_ms),
                )
            })
            .collect();

        for (collection, state) in &self.states {
            if let Some(local) = state.local() {
                let ids: std::collections::BTreeSet<String> = local.row_ids().into_iter().collect();
                if !ids.is_empty() {
                    let key = collection.clone();
                    let coll_bytes = ids.iter().fold(
                        key.capacity()
                            .saturating_add(super::live_ids::TREE_ENTRY_BYTES),
                        |bytes, id| {
                            bytes
                                .saturating_add(id.capacity())
                                .saturating_add(super::live_ids::TREE_ENTRY_BYTES)
                        },
                    );
                    live_id_bytes = live_id_bytes.saturating_add(coll_bytes);
                    live_id_collection_bytes.insert(collection.clone(), coll_bytes);
                    live_ids.insert(key, ids);
                }
                rotated.insert(collection.clone(), Arc::clone(state));
                continue;
            }
            let sync_peer = Self::collection_peer_id(new_peer_id, collection);
            let local_peer = if self.local_only {
                sync_peer
            } else {
                Self::local_only_peer_id(new_peer_id, collection)
            };

            let view_state = if self.local_only {
                state
                    .rekey(collection, local_peer)
                    .map_err(|e| {
                        LiteError::crdt(&format!("peer-id rotation of '{collection}'"), e)
                    })?
                    .state
            } else if let Some(sync_cell) = self.sync_states.get(collection) {
                let rekeyed_sync = sync_cell.rekey(collection, sync_peer).map_err(|e| {
                    LiteError::crdt(&format!("sync peer-id rotation of '{collection}'"), e)
                })?;
                for row in &rekeyed_sync.rows {
                    let delta_bytes = rekeyed_sync
                        .state
                        .export_local_range(row.from_counter, row.to_counter)
                        .map_err(|e| {
                            LiteError::crdt(
                                &format!(
                                    "peer-id rotation of '{collection}' exporting row '{}'",
                                    row.row_id
                                ),
                                e,
                            )
                        })?;
                    if delta_bytes.is_empty() {
                        continue;
                    }
                    let (valid_from_ms, valid_until_ms) = named_valid_time
                        .get(&(collection.as_str(), row.row_id.as_str()))
                        .copied()
                        .unwrap_or((None, None));
                    pending.push(PendingDelta {
                        mutation_id: next_mutation_id,
                        collection: collection.clone(),
                        document_id: row.row_id.clone(),
                        delta_bytes,
                        seq: 0,
                        valid_from_ms,
                        valid_until_ms,
                        interval_only: false,
                        history_ordinal: None,
                        local_intent: None,
                    });
                    next_mutation_id += 1;
                }
                let sync_snapshot = rekeyed_sync.state.export_snapshot().map_err(|e| {
                    LiteError::crdt(&format!("rotation sync snapshot of '{collection}'"), e)
                })?;
                let view_state =
                    nodedb_crdt::CrdtState::from_local_snapshot(local_peer, &sync_snapshot)
                        .map_err(|e| {
                            LiteError::crdt(&format!("rotation view build of '{collection}'"), e)
                        })?;
                let rekeyed_local = state.rekey(collection, local_peer).map_err(|e| {
                    LiteError::crdt(&format!("peer-id rotation of '{collection}'"), e)
                })?;
                for row in &rekeyed_local.rows {
                    if rekeyed_sync.state.row_exists(collection, &row.row_id) {
                        continue;
                    }
                    let delta = rekeyed_local
                        .state
                        .export_local_range(row.from_counter, row.to_counter)
                        .map_err(|e| {
                            LiteError::crdt(
                                &format!(
                                    "peer-id rotation local row '{}' of '{collection}'",
                                    row.row_id
                                ),
                                e,
                            )
                        })?;
                    if !delta.is_empty() {
                        view_state.import_local(&delta).map_err(|e| {
                            LiteError::crdt(&format!("rotation view import of '{collection}'"), e)
                        })?;
                    }
                }
                rotated_sync.insert(
                    collection.clone(),
                    Arc::new(CrdtCell::new(rekeyed_sync.state)),
                );
                view_state
            } else {
                state
                    .rekey(collection, local_peer)
                    .map_err(|e| {
                        LiteError::crdt(&format!("peer-id rotation of '{collection}'"), e)
                    })?
                    .state
            };

            let ids: std::collections::BTreeSet<String> = view_state
                .row_ids(collection)
                .into_iter()
                .filter(|id| view_state.row_exists(collection, id))
                .collect();
            if !ids.is_empty() {
                let key = collection.clone();
                let coll_bytes = ids.iter().fold(
                    key.capacity()
                        .saturating_add(super::live_ids::TREE_ENTRY_BYTES),
                    |bytes, id| {
                        bytes
                            .saturating_add(id.capacity())
                            .saturating_add(super::live_ids::TREE_ENTRY_BYTES)
                    },
                );
                live_id_bytes = live_id_bytes.saturating_add(coll_bytes);
                live_id_collection_bytes.insert(collection.clone(), coll_bytes);
                live_ids.insert(key, ids);
            }
            rotated.insert(collection.clone(), Arc::new(CrdtCell::new(view_state)));
        }

        drop(named_valid_time);
        // Native state and peer identity remain unchanged until every
        // collection rebuild succeeds.
        self.states = rotated;
        self.sync_states = rotated_sync;
        self.live_ids = live_ids;
        self.live_id_bytes = live_id_bytes;
        self.live_id_collection_bytes = live_id_collection_bytes;
        self.clear_pending_deltas();
        let mut rotated_bytes = 0usize;
        for delta in &pending {
            rotated_bytes = rotated_bytes.saturating_add(delta.delta_bytes.len());
            self.mark_delta_unpersisted(delta.mutation_id);
        }
        self.pending_delta_bytes = rotated_bytes;
        self.pending_deltas = pending;
        self.acked_versions.clear();
        self.next_mutation_id
            .store(next_mutation_id, Ordering::Relaxed);
        self.peer_id = new_peer_id;
        // The rebuilt documents share no history with the stored bases. An
        // update exported against a stored frontier would replay on top of
        // the old operations, so every collection writes a fresh checkpoint.
        self.flushed_versions.clear();
        self.checkpoint_bytes.clear();
        self.delta_bytes.clear();
        self.clear_sync_persistence_marks(None);
        let rotated: Vec<String> = self.states.keys().cloned().collect();
        for collection in &rotated {
            self.advance_state_epoch(collection);
        }
        self.sync_published();
        for collection in &rotated {
            self.bump_structural_epoch(collection);
        }

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use loro::LoroValue;

    use super::*;

    fn engine_with_rows() -> CrdtEngine {
        let mut engine = CrdtEngine::new(11).expect("engine");
        engine
            .upsert(
                "users",
                "u1",
                &[("name", LoroValue::String("alice".into()))],
            )
            .expect("u1");
        engine
            .upsert("users", "u2", &[("name", LoroValue::String("bob".into()))])
            .expect("u2");
        engine
            .upsert("orders", "o1", &[("total", LoroValue::I64(10))])
            .expect("o1");
        engine
    }

    #[test]
    fn rotation_adopts_the_new_base_id_everywhere() {
        let mut engine = engine_with_rows();

        engine.rotate_peer_id(22).expect("rotate");

        assert_eq!(engine.peer_id(), 22);
        for collection in ["users", "orders"] {
            let expected = CrdtEngine::collection_peer_id(22, collection);
            assert_eq!(
                engine.state_peer_id(collection),
                Some(expected),
                "'{collection}' must author under the rotated identity"
            );
        }
    }

    #[test]
    fn rotation_preserves_every_row() {
        let mut engine = engine_with_rows();

        engine.rotate_peer_id(22).expect("rotate");

        assert_eq!(
            engine.read_field("users", "u1", "name"),
            Some(LoroValue::String("alice".into()))
        );
        assert_eq!(
            engine.read_field("users", "u2", "name"),
            Some(LoroValue::String("bob".into()))
        );
        assert_eq!(
            engine.read_field("orders", "o1", "total"),
            Some(LoroValue::I64(10))
        );
    }

    #[test]
    fn rotation_queues_every_row_for_repush() {
        let mut engine = engine_with_rows();
        engine.clear_pending_deltas();

        engine.rotate_peer_id(22).expect("rotate");

        let pending = engine.pending_deltas();
        assert_eq!(
            pending.len(),
            3,
            "Origin has never seen the rebuilt document; every row must be re-pushed"
        );
        for (collection, document_id) in [("users", "u1"), ("users", "u2"), ("orders", "o1")] {
            assert!(
                pending
                    .iter()
                    .any(|d| d.collection == collection && d.document_id == document_id),
                "{collection}/{document_id} was not queued"
            );
        }
        assert!(
            pending.iter().all(|d| d.seq == 0),
            "a rotated delta must take a fresh stream seq"
        );
    }

    #[test]
    fn rotation_drops_acked_watermarks() {
        let mut engine = engine_with_rows();
        engine.set_acked_version("users", 42);

        engine.rotate_peer_id(22).expect("rotate");

        assert_eq!(
            engine.acked_version("users"),
            0,
            "the rebuilt document shares no version history with what Origin acked"
        );
    }

    #[test]
    fn rotating_to_the_same_id_is_refused() {
        let mut engine = engine_with_rows();
        assert!(
            engine.rotate_peer_id(11).is_err(),
            "a rotation that changes nothing must not report success"
        );
    }
}
