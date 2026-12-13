// SPDX-License-Identifier: Apache-2.0

//! Load local-only document rows, and convert the store to the open mode.
//!
//! Local-only mode stores each document as one row holding its current
//! value. Sync mode stores each collection as a Loro checkpoint and updates.
//! A store opened in the other mode converts in one storage batch, so a
//! crash during the conversion leaves the store readable in its old form.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use nodedb_types::Namespace;
use nodedb_types::error::{NodeDbError, NodeDbResult};

use crate::engine::crdt::CrdtEngine;
use crate::engine::crdt::engine::local_resync::next_lamport;
use crate::engine::crdt::engine::local_rows::{
    StoredNode, collection_from_lamport_key, collection_from_marker, decode_node, encode_node,
    local_collection_key, local_collection_prefix, local_lamport_key, local_lamport_prefix,
    local_row_key, local_row_prefix, row_from_key,
};
use crate::identity::LiteIdentity;
use crate::nodedb::core::types::{META_CRDT_DELTAS, NodeDbLite};
use crate::storage::access::StoreAccess;
use crate::storage::corruption::CorruptionPolicy;
use crate::storage::engine::{StorageEngine, WriteOp};

use super::CrdtTarget;

/// Stored rows per collection, in id order.
type StoredRows = BTreeMap<String, Vec<(String, StoredNode)>>;

/// Keys of the local-only form a sync open removes.
struct StoredKeys {
    rows: Vec<Vec<u8>>,
    markers: Vec<Vec<u8>>,
    floors: Vec<Vec<u8>>,
}

impl<S: StorageEngine> NodeDbLite<S> {
    /// Load stored rows into `crdt`, then convert the store to the open mode.
    ///
    /// `crdt` already holds the Loro collections restore found. A collection
    /// stored both ways is refused as corrupt. A sync open builds the rows
    /// above their Lamport floors. A local-only open loads them as they are.
    /// A read-only open converts in memory and writes nothing.
    pub(in crate::nodedb::core::open) async fn settle_crdt_mode(
        storage: &Arc<S>,
        crdt: &mut CrdtEngine,
        identity: &mut LiteIdentity,
        target: CrdtTarget,
        policy: CorruptionPolicy,
    ) -> NodeDbResult<()> {
        let (rows, row_keys) = Self::read_stored_rows(storage, policy).await?;
        let markers: Vec<Vec<u8>> = storage
            .scan_prefix(Namespace::LoroState, local_collection_prefix())
            .await?
            .into_iter()
            .map(|(key, _)| key)
            .collect();
        let marked: BTreeSet<String> = markers
            .iter()
            .filter_map(|key| collection_from_marker(key))
            .map(str::to_owned)
            .collect();
        let mut row_collections = rows;
        for collection in &marked {
            row_collections.entry(collection.clone()).or_default();
        }
        let floor_entries = storage
            .scan_prefix(Namespace::LoroState, local_lamport_prefix())
            .await?;
        let mut floors = BTreeMap::new();
        let mut floor_keys = Vec::with_capacity(floor_entries.len());
        for (key, value) in floor_entries {
            let (Some(collection), Ok(bytes)) = (
                collection_from_lamport_key(&key),
                <[u8; 4]>::try_from(value.as_slice()),
            ) else {
                return Err(NodeDbError::segment_corrupted(format!(
                    "local-only Lamport floor '{}' is malformed. It has been left in place",
                    String::from_utf8_lossy(&key)
                )));
            };
            floors.insert(collection.to_owned(), u32::from_le_bytes(bytes));
            floor_keys.push(key);
        }
        let access = match target {
            CrdtTarget::Loro => {
                if !row_collections.is_empty() {
                    let removed = StoredKeys {
                        rows: row_keys,
                        markers,
                        floors: floor_keys,
                    };
                    Self::convert_rows_to_loro(
                        storage,
                        crdt,
                        identity,
                        &row_collections,
                        &floors,
                        removed,
                    )
                    .await?;
                }
                return Ok(());
            }
            CrdtTarget::Rows(access) => access,
        };
        for (collection, documents) in &row_collections {
            if crdt.state(collection).is_some() {
                return Err(NodeDbError::segment_corrupted(format!(
                    "collection '{collection}' is stored both as local-only rows and as a Loro \
                     document. Both have been left in place"
                )));
            }
            crdt.adopt_stored_rows(collection, documents)
                .map_err(NodeDbError::from)?;
            if marked.contains(collection) {
                crdt.adopt_local_marker(collection);
            }
        }
        Self::convert_to_rows(storage, crdt, &row_collections, access).await
    }

    /// Every stored row, grouped by collection, and every row key.
    async fn read_stored_rows(
        storage: &Arc<S>,
        policy: CorruptionPolicy,
    ) -> NodeDbResult<(StoredRows, Vec<Vec<u8>>)> {
        let entries = storage
            .scan_prefix(Namespace::LoroState, local_row_prefix())
            .await?;
        let mut rows = StoredRows::new();
        let mut keys = Vec::with_capacity(entries.len());
        for (key, envelope) in entries {
            let Some((collection, doc_id)) = row_from_key(&key) else {
                return Err(NodeDbError::segment_corrupted(format!(
                    "local-only row key '{}' names no collection and document. It has been \
                     left in place",
                    String::from_utf8_lossy(&key)
                )));
            };
            let Some(body) = crate::storage::checksum::unwrap(&envelope) else {
                if !policy.may_discard() {
                    return Err(NodeDbError::segment_corrupted(format!(
                        "local-only document '{collection}'/'{doc_id}' failed its CRC32C check. \
                         It has been left in place; opening past it would lose the document"
                    )));
                }
                tracing::error!(
                    collection,
                    doc_id,
                    "local-only document failed its CRC32C check; the caller opted into \
                     discarding corrupted state, so the document is dropped"
                );
                keys.push(key);
                continue;
            };
            let node = decode_node(&key, &body).map_err(NodeDbError::from)?;
            rows.entry(collection.to_owned())
                .or_default()
                .push((doc_id.to_owned(), node));
            keys.push(key);
        }
        Ok((rows, keys))
    }

    /// Local-only open: store every Loro collection as rows, remove every
    /// Loro key and every queued delta, in one batch.
    ///
    /// A read-only `access` builds the rows in memory and writes no batch.
    async fn convert_to_rows(
        storage: &Arc<S>,
        crdt: &mut CrdtEngine,
        row_collections: &StoredRows,
        access: StoreAccess,
    ) -> NodeDbResult<()> {
        let mut ops = Vec::new();
        for prefix in [
            CrdtEngine::snapshot_key_prefix(),
            CrdtEngine::state_delta_key_prefix(),
            CrdtEngine::sync_snapshot_key_prefix(),
            CrdtEngine::sync_state_delta_key_prefix(),
        ] {
            for (key, _) in storage.scan_prefix(Namespace::LoroState, prefix).await? {
                ops.push(WriteOp::Delete {
                    ns: Namespace::LoroState,
                    key,
                });
            }
        }
        for collection in crdt.state_collections() {
            if row_collections.contains_key(&collection) {
                continue;
            }
            let Some(cell) = crdt.state(&collection) else {
                continue;
            };
            let (stored, floor) = cell.with_state(|state| -> NodeDbResult<_> {
                let stored =
                    CrdtEngine::stored_rows(&collection, state).map_err(NodeDbError::from)?;
                // Documents rebuilt for sync later author above this floor.
                let floor = next_lamport(&collection, state).map_err(NodeDbError::from)?;
                Ok((stored, floor))
            })?;
            ops.push(WriteOp::Put {
                ns: Namespace::LoroState,
                key: local_lamport_key(&collection),
                value: floor.to_le_bytes().to_vec(),
            });
            for (doc_id, node) in &stored {
                ops.push(WriteOp::Put {
                    ns: Namespace::LoroState,
                    key: local_row_key(&collection, doc_id).map_err(NodeDbError::from)?,
                    value: crate::storage::checksum::wrap(
                        &encode_node(node).map_err(NodeDbError::from)?,
                    ),
                });
            }
            // A document loaded with history is rebuilt from its values.
            crdt.adopt_stored_rows(&collection, &stored)
                .map_err(NodeDbError::from)?;
            ops.push(WriteOp::Put {
                ns: Namespace::LoroState,
                key: local_collection_key(&collection),
                value: Vec::new(),
            });
        }
        for (key, _) in storage
            .scan_prefix(Namespace::Crdt, CrdtEngine::delta_key())
            .await?
        {
            ops.push(WriteOp::Delete {
                ns: Namespace::Crdt,
                key,
            });
        }
        if storage
            .get(Namespace::Crdt, META_CRDT_DELTAS)
            .await?
            .is_some()
        {
            ops.push(WriteOp::Delete {
                ns: Namespace::Crdt,
                key: META_CRDT_DELTAS.to_vec(),
            });
        }
        if ops.is_empty() {
            return Ok(());
        }
        if access.persists() {
            storage.batch_write(&ops).await?;
        }
        for collection in crdt.state_collections() {
            if !row_collections.contains_key(&collection) {
                crdt.adopt_local_marker(&collection);
                crdt.clear_dirty_rows(&collection);
            }
        }
        Ok(())
    }

    /// Sync open over rows: store every collection as a Loro checkpoint and
    /// remove every row, marker and Lamport floor, in one batch.
    ///
    /// Origin can hold operations this replica authored before under its
    /// peer id, so the replica adopts a new peer id first. Each collection is
    /// built from its rows above its Lamport floor, so the rows win over the
    /// values Origin holds. Each row is queued for push: Origin has none of
    /// the local-only writes, and a later update must apply on top of them.
    async fn convert_rows_to_loro(
        storage: &Arc<S>,
        crdt: &mut CrdtEngine,
        identity: &mut LiteIdentity,
        rows: &StoredRows,
        floors: &BTreeMap<String, u32>,
        removed: StoredKeys,
    ) -> NodeDbResult<()> {
        let peer_id = identity.rotate_peer_id(&**storage).await?;
        crdt.adopt_rows_for_sync(peer_id, rows, floors)
            .map_err(NodeDbError::from)?;

        let mut ops = Vec::new();
        for key in removed
            .rows
            .into_iter()
            .chain(removed.markers)
            .chain(removed.floors)
        {
            ops.push(WriteOp::Delete {
                ns: Namespace::LoroState,
                key,
            });
        }
        for prefix in [
            CrdtEngine::state_delta_key_prefix(),
            CrdtEngine::sync_state_delta_key_prefix(),
        ] {
            for (key, _) in storage.scan_prefix(Namespace::LoroState, prefix).await? {
                ops.push(WriteOp::Delete {
                    ns: Namespace::LoroState,
                    key,
                });
            }
        }
        let mut bases = Vec::new();
        let mut sync_bases = Vec::new();
        for collection in crdt.state_collections() {
            let snapshot = crdt
                .export_snapshot(&collection)
                .map_err(NodeDbError::from)?;
            bases.push((collection.clone(), snapshot.len()));
            ops.push(WriteOp::Put {
                ns: Namespace::LoroState,
                key: CrdtEngine::snapshot_key_for(&collection),
                value: crate::storage::checksum::wrap(&snapshot),
            });
            let sync_snapshot = crdt
                .export_sync_snapshot(&collection)
                .map_err(NodeDbError::from)?;
            if !sync_snapshot.is_empty() {
                sync_bases.push((collection.clone(), sync_snapshot.len()));
                ops.push(WriteOp::Put {
                    ns: Namespace::LoroState,
                    key: CrdtEngine::sync_snapshot_key_for(&collection),
                    value: crate::storage::checksum::wrap(&sync_snapshot),
                });
            }
        }
        let retired: Vec<(u64, u64)> = crdt.pending_retirements().collect();
        for (id, _) in &retired {
            ops.push(WriteOp::Delete {
                ns: Namespace::Crdt,
                key: CrdtEngine::delta_storage_key(*id),
            });
        }
        let mut written = Vec::new();
        for (delta, revision) in crdt.pending_deltas_needing_write() {
            ops.push(WriteOp::Put {
                ns: Namespace::Crdt,
                key: CrdtEngine::delta_storage_key(delta.mutation_id),
                value: CrdtEngine::serialize_delta(delta).map_err(NodeDbError::from)?,
            });
            written.push((delta.mutation_id, revision));
        }
        crate::nodedb::append_incremental_crdt_queue_metadata(
            &mut ops,
            crdt.pending_max_mutation_id(),
        );
        storage.batch_write(&ops).await?;
        crdt.mark_pending_deltas_persisted(written);
        crdt.mark_pending_retirements_persisted(retired);
        for (collection, base) in bases {
            let Some(version) = crdt.state(&collection).map(|s| s.oplog_version_vector()) else {
                continue;
            };
            crdt.adopt_persisted_state(&collection, version, base, 0, 0);
        }
        for (collection, base) in sync_bases {
            let Some(version) = crdt
                .sync_state(&collection)
                .map(|s| s.oplog_version_vector())
            else {
                continue;
            };
            crdt.adopt_persisted_sync_state(&collection, version, base, 0, 0);
        }
        tracing::warn!(
            peer_id,
            "converted local-only rows to Loro checkpoints under a new peer id and queued every \
             row for push"
        );
        Ok(())
    }
}
