// SPDX-License-Identifier: BUSL-1.1

//! Rebuild local-only documents for sync so they win over what Origin holds.
//!
//! A Loro map resolves concurrent writes to one key by Lamport timestamp. A
//! document built fresh authors from Lamport zero, so an older value Origin
//! holds for the same key would win the merge. Leaving sync mode records one
//! past the highest Lamport timestamp of each collection. Rebuilding for sync
//! first authors a scratch text of that many characters and deletes it. Every
//! row written after it then carries a higher Lamport timestamp than any
//! operation the collection held before. The scratch text stores no document
//! value and no document id.

use std::collections::BTreeMap;
use std::sync::atomic::Ordering;

use loro::{LoroDoc, LoroText};
use nodedb_crdt::CrdtState;

use crate::error::LiteError;

use std::sync::Arc;

use super::cell::CrdtCell;
use super::local_rows::{StoredNode, insert_into_map, loro_error, structural_copy};
use super::types::{CrdtEngine, LAMPORT_PAD_KEY, PendingDelta};

/// Document id a queued delta names when it carries no single row.
const COLLECTION_DELTA_ID: &str = "*";

/// One past the highest Lamport timestamp of `collection` in `state`.
pub(crate) fn next_lamport(collection: &str, state: &CrdtState) -> Result<u32, LiteError> {
    let doc = structural_copy(collection, state)?;
    let mut next = 0u32;
    for id in doc.oplog_frontiers().iter() {
        let Some(change) = doc.get_change(id) else {
            continue;
        };
        let offset = u32::try_from(id.counter.saturating_sub(change.id.counter)).map_err(|_| {
            LiteError::Corrupted {
                detail: format!(
                    "'{collection}' has a frontier operation before its own change. \
                     Recover the collection before reopening"
                ),
            }
        })?;
        next = next.max(change.lamport.saturating_add(offset).saturating_add(1));
    }
    Ok(next)
}

/// A collection rebuilt under `peer_id`, with the counter range of each
/// queued delta: `(document id, from, to)`.
struct SyncedState {
    state: CrdtState,
    ranges: Vec<(String, i32, i32)>,
}

fn local_counter(doc: &LoroDoc, peer_id: u64) -> i32 {
    doc.oplog_vv().get(&peer_id).copied().unwrap_or(0)
}

/// Build `collection` from `rows` under `peer_id`, authoring above `floor`.
fn build_synced_state(
    peer_id: u64,
    collection: &str,
    rows: &[(String, StoredNode)],
    floor: u32,
) -> Result<SyncedState, LiteError> {
    let fail = |error| loro_error(collection, error);
    let doc = LoroDoc::new();
    doc.set_peer_id(peer_id).map_err(fail)?;
    let root = doc.get_map(collection);
    let mut ranges = Vec::with_capacity(rows.len().saturating_add(1));
    let pad = usize::try_from(floor).map_err(|_| LiteError::ProgramLimitExceeded {
        detail: format!("Lamport floor {floor} of '{collection}' exceeds this platform's memory"),
    })?;
    if pad > 0 {
        // Three changes, so the checkpoint keeps only the key deletion.
        let text = root
            .insert_container(LAMPORT_PAD_KEY, LoroText::new())
            .map_err(fail)?;
        text.insert(0, &"0".repeat(pad)).map_err(fail)?;
        doc.commit();
        text.delete(0, pad).map_err(fail)?;
        doc.commit();
        root.delete(LAMPORT_PAD_KEY).map_err(fail)?;
        doc.commit();
        ranges.push((
            COLLECTION_DELTA_ID.to_owned(),
            0,
            local_counter(&doc, peer_id),
        ));
    }
    for (doc_id, node) in rows {
        let from = local_counter(&doc, peer_id);
        insert_into_map(collection, &root, doc_id, node)?;
        doc.commit();
        let to = local_counter(&doc, peer_id);
        if to > from {
            ranges.push((doc_id.clone(), from, to));
        }
    }
    let snapshot = doc
        .export(loro::ExportMode::Snapshot)
        .map_err(|error| LiteError::Storage {
            detail: format!("rebuilt document '{collection}' failed to export: {error}"),
        })?;
    let state = CrdtState::from_local_snapshot(peer_id, &snapshot)
        .map_err(|e| LiteError::crdt(&format!("rebuilt document '{collection}'"), e))?;
    Ok(SyncedState { state, ranges })
}

impl CrdtEngine {
    /// Adopt `new_peer_id` and build every collection from its stored rows
    /// for sync. Each collection authors above its entry in `floors`.
    ///
    /// Origin has none of the local-only writes, so every row is queued for
    /// push. The scratch text that raises the Lamport timestamp is queued
    /// first, because every row depends on it. Each document's history
    /// starts at this rebuild and stays full, so older Origin deltas import.
    ///
    /// A store that also holds Loro documents mixes both forms, which is
    /// refused as corrupt.
    pub(crate) fn adopt_rows_for_sync(
        &mut self,
        new_peer_id: u64,
        rows: &BTreeMap<String, Vec<(String, StoredNode)>>,
        floors: &BTreeMap<String, u32>,
    ) -> Result<(), LiteError> {
        self.check_all_preparation_leases()?;
        if let Some(collection) = self.states.keys().chain(self.sync_states.keys()).next() {
            return Err(LiteError::Corrupted {
                detail: format!(
                    "the store holds local-only rows and the Loro document '{collection}'. \
                     Both have been left in place"
                ),
            });
        }
        let mut built = Vec::with_capacity(rows.len());
        for (collection, documents) in rows {
            let peer_id = Self::collection_peer_id(new_peer_id, collection);
            let local_peer = Self::local_only_peer_id(new_peer_id, collection);
            let floor = floors.get(collection).copied().unwrap_or(0);
            let SyncedState { state, ranges } =
                build_synced_state(peer_id, collection, documents, floor)?;
            let snapshot = state
                .export_snapshot()
                .map_err(|e| LiteError::crdt(&format!("rebuilt snapshot of '{collection}'"), e))?;
            let view_state = CrdtState::from_local_snapshot(local_peer, &snapshot)
                .map_err(|e| LiteError::crdt(&format!("rebuilt view of '{collection}'"), e))?;
            let mut deltas = Vec::with_capacity(ranges.len());
            for (doc_id, from, to) in ranges {
                let bytes = state
                    .export_local_range(from, to)
                    .map_err(|e| LiteError::crdt(&format!("rebuilt delta of '{collection}'"), e))?;
                deltas.push((doc_id, bytes));
            }
            built.push((collection.clone(), view_state, state, deltas));
        }
        self.peer_id = new_peer_id;
        self.acked_versions.clear();
        for (collection, view_state, sync_state, deltas) in built {
            self.install_fresh(&collection, view_state);
            self.sync_states
                .insert(collection.clone(), Arc::new(CrdtCell::new(sync_state)));
            self.clear_sync_persistence_marks(Some(&collection));
            for (document_id, delta_bytes) in deltas {
                if delta_bytes.is_empty() {
                    continue;
                }
                let mutation_id = self.next_mutation_id.fetch_add(1, Ordering::Relaxed);
                self.pending_delta_bytes =
                    self.pending_delta_bytes.saturating_add(delta_bytes.len());
                self.pending_deltas.push(PendingDelta {
                    mutation_id,
                    collection: collection.clone(),
                    document_id,
                    delta_bytes,
                    seq: 0,
                    valid_from_ms: None,
                    valid_until_ms: None,
                    interval_only: false,
                    history_ordinal: None,
                    local_intent: None,
                });
                self.mark_delta_unpersisted(mutation_id);
            }
            self.reconcile_live_collection(&collection)?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use loro::LoroValue;

    use super::super::local_rows::StoredNode;
    use super::{CrdtEngine, next_lamport};

    fn row(value: &str) -> StoredNode {
        StoredNode::Map {
            entries: vec![(
                "v".to_owned(),
                StoredNode::Scalar {
                    value: nodedb_types::Value::String(value.to_owned()),
                },
            )],
        }
    }

    /// Origin holds `v1` from the old peer. The rebuilt `v2` must win the
    /// merge on Origin and on the device.
    #[test]
    fn rows_rebuilt_above_the_floor_win_over_origin() {
        let mut old = CrdtEngine::new(1).unwrap();
        for n in 0..50 {
            old.upsert("docs", "a", &[("v", LoroValue::I64(n))])
                .unwrap();
        }
        old.upsert("docs", "a", &[("v", LoroValue::String("v1".into()))])
            .unwrap();
        let origin_bytes = old.export_snapshot("docs").unwrap();
        let floor = old
            .state("docs")
            .unwrap()
            .with_state(|s| next_lamport("docs", s))
            .unwrap();
        assert!(floor > 50);

        let rows = BTreeMap::from([("docs".to_owned(), vec![("a".to_owned(), row("v2"))])]);
        let floors = BTreeMap::from([("docs".to_owned(), floor)]);
        let mut device = CrdtEngine::new(1).unwrap();
        device.adopt_rows_for_sync(2, &rows, &floors).unwrap();

        let mut origin = CrdtEngine::new(9).unwrap();
        origin.import_remote("docs", &origin_bytes).unwrap();
        for delta in device.pending_deltas().to_vec() {
            origin
                .import_remote(&delta.collection, &delta.delta_bytes)
                .unwrap();
        }
        assert_eq!(
            origin.read_field("docs", "a", "v"),
            Some(LoroValue::String("v2".into()))
        );
        device.import_remote("docs", &origin_bytes).unwrap();
        assert_eq!(
            device.read_field("docs", "a", "v"),
            Some(LoroValue::String("v2".into()))
        );
        assert_eq!(
            device.state("docs").unwrap().row_ids("docs"),
            vec!["a".to_string()]
        );
    }
}
