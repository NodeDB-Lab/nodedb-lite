// SPDX-License-Identifier: Apache-2.0

//! Restore each collection's isolated sync-authoring Loro document at open.

use std::collections::HashMap;
use std::sync::Arc;

use nodedb_types::Namespace;
use nodedb_types::error::{NodeDbError, NodeDbResult};

use crate::engine::crdt::CrdtEngine;
use crate::nodedb::core::types::NodeDbLite;
use crate::storage::corruption::CorruptionPolicy;
use crate::storage::engine::StorageEngine;

impl<S: StorageEngine> NodeDbLite<S> {
    pub(super) async fn restore_sync_states(
        storage: &Arc<S>,
        crdt: &mut CrdtEngine,
        view_bases: &HashMap<String, usize>,
        policy: CorruptionPolicy,
    ) -> NodeDbResult<()> {
        let snapshot_entries = storage
            .scan_prefix(Namespace::LoroState, CrdtEngine::sync_snapshot_key_prefix())
            .await?;
        let mut base_bytes: HashMap<String, usize> = HashMap::new();
        for (key, envelope) in &snapshot_entries {
            let Some(collection) = CrdtEngine::collection_from_sync_snapshot_key(key) else {
                tracing::error!(
                    "CRDT sync snapshot key is not a valid `sync_snapshot:<collection>` entry — skipping."
                );
                continue;
            };
            match crate::storage::checksum::unwrap(envelope) {
                Some(snapshot) => {
                    base_bytes.insert(collection.to_string(), snapshot.len());
                    crdt.import_sync_snapshot(collection, &snapshot)?;
                }
                None => {
                    if !policy.may_discard() {
                        return Err(NodeDbError::segment_corrupted(format!(
                            "CRDT sync snapshot for collection '{collection}' failed its CRC32C \
                             check. The snapshot has been left in place; opening past it would \
                             silently drop sync-authoring history."
                        )));
                    }
                    tracing::error!(
                        collection = %collection,
                        "CRDT sync snapshot CRC32C mismatch — discarding corrupted sync state."
                    );
                    if let Err(e) = storage.delete(Namespace::LoroState, key).await {
                        tracing::error!(
                            collection = %collection,
                            error = %e,
                            "failed to delete corrupted CRDT sync snapshot"
                        );
                    }
                }
            }
        }

        let mut delta_bytes: HashMap<String, usize> = HashMap::new();
        let mut next_delta_seq: HashMap<String, u64> = HashMap::new();
        let delta_entries = storage
            .scan_prefix(
                Namespace::LoroState,
                CrdtEngine::sync_state_delta_key_prefix(),
            )
            .await?;
        let mut orphaned_keys: Vec<&[u8]> = Vec::new();
        for (key, envelope) in &delta_entries {
            let Some((collection, seq)) = CrdtEngine::sync_state_delta_from_key(key) else {
                tracing::error!(
                    "CRDT sync update key is not a valid `sync_delta:<collection>:<seq>` entry — skipping."
                );
                continue;
            };
            if !base_bytes.contains_key(collection) {
                if !policy.may_discard() {
                    return Err(NodeDbError::segment_corrupted(format!(
                        "CRDT sync update '{collection}' #{seq} has no base snapshot to apply to, \
                         so it has been left in place."
                    )));
                }
                tracing::error!(
                    collection = %collection,
                    seq,
                    "CRDT sync update has no base snapshot — discarding it."
                );
                orphaned_keys.push(key);
                continue;
            }
            let Some(update) = crate::storage::checksum::unwrap(envelope) else {
                return Err(NodeDbError::segment_corrupted(format!(
                    "CRDT sync update '{collection}' #{seq} failed its CRC32C check"
                )));
            };
            delta_bytes
                .entry(collection.to_string())
                .and_modify(|n| *n += update.len())
                .or_insert(update.len());
            next_delta_seq.insert(collection.to_string(), seq + 1);
            crdt.import_sync_local(collection, &update)?;
        }
        for key in orphaned_keys {
            if let Err(e) = storage.delete(Namespace::LoroState, key).await {
                tracing::error!(error = %e, "failed to delete orphaned CRDT sync update");
            }
        }

        for (collection, base) in &base_bytes {
            let Some(version) = crdt
                .sync_state(collection)
                .map(|s| s.oplog_version_vector())
            else {
                continue;
            };
            crdt.adopt_persisted_sync_state(
                collection,
                version,
                *base,
                delta_bytes.get(collection).copied().unwrap_or(0),
                next_delta_seq.get(collection).copied().unwrap_or(0),
            );
        }

        // Pre-isolation DB migration: if a collection has no `sync_snapshot:` on
        // disk yet, migrate its view state into `sync_states` only when it
        // contains ops authored under `collection_peer_id`. Collections that
        // only received `sync = false` writes (e.g. ShapeSnapshot) stay absent.
        for collection in view_bases.keys() {
            if !base_bytes.contains_key(collection) {
                crdt.init_legacy_sync_state_from_view(collection)?;
            }
        }

        Ok(())
    }
}
