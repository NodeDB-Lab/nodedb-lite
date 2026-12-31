// SPDX-License-Identifier: Apache-2.0

//! Field-level local intent tracking and remote CRDT import helpers for
//! conflict-safe synchronization (`nodedb-lite#70` and `#71`).

use std::collections::BTreeMap;

use loro::LoroValue;
use nodedb_crdt::CrdtState;
use nodedb_types::Value;

use super::types::PendingDelta;
use crate::error::LiteError;

/// Field-level intent recorded on a pending outbound delta so incoming remote
/// pushes can preserve unsent local edits without creating echo deltas.
#[derive(
    Debug,
    Clone,
    PartialEq,
    serde::Serialize,
    serde::Deserialize,
    zerompk::ToMessagePack,
    zerompk::FromMessagePack,
)]
pub enum PendingRowIntent {
    /// Local write created a row that did not exist before this write.
    Create { fields: Vec<(String, Value)> },
    /// Local write modified an existing row; stores only fields added/changed
    /// or removed relative to the row's pre-image before this write.
    Patch {
        set_fields: Vec<(String, Value)>,
        removed_fields: Vec<String>,
    },
    /// Local write deleted the row.
    Delete,
}

/// Latest remote base image and valid interval received for a row while one
/// or more local deltas for that row are still pending at Origin.
#[derive(Debug, Clone)]
pub(crate) struct RemoteBaseEntry {
    pub(crate) fields: Option<Vec<(String, LoroValue)>>,
    pub(crate) valid_interval: (i64, i64),
}

pub(crate) type MergedRemoteView = (Option<Vec<(String, LoroValue)>>, Option<(i64, i64)>);

/// Diff `pre` and `post` Loro row images into a compact [`PendingRowIntent`].
pub(super) fn compute_row_intent(
    pre: Option<&LoroValue>,
    post: Option<&LoroValue>,
) -> Result<Option<PendingRowIntent>, LiteError> {
    match (pre, post) {
        (_, None) => Ok(Some(PendingRowIntent::Delete)),
        (None, Some(after)) => {
            let map = loro_row_to_value_map(after)?;
            Ok(Some(PendingRowIntent::Create {
                fields: map.into_iter().collect(),
            }))
        }
        (Some(before), Some(after)) => {
            let before_map = loro_row_to_value_map(before)?;
            let after_map = loro_row_to_value_map(after)?;
            let mut set_fields = Vec::new();
            for (k, v) in &after_map {
                if before_map.get(k) != Some(v) {
                    set_fields.push((k.clone(), v.clone()));
                }
            }
            let removed_fields: Vec<String> = before_map
                .keys()
                .filter(|k| !after_map.contains_key(*k))
                .cloned()
                .collect();
            if set_fields.is_empty() && removed_fields.is_empty() {
                Ok(None)
            } else {
                Ok(Some(PendingRowIntent::Patch {
                    set_fields,
                    removed_fields,
                }))
            }
        }
    }
}

/// Fold pending outbound deltas (in ascending `mutation_id` order) on top of
/// the latest remote base image to produce the effective local view.
pub(crate) fn fold_pending_onto_base(
    base: Option<Vec<(String, LoroValue)>>,
    current_local: Option<&LoroValue>,
    deltas: &[&PendingDelta],
    collection: &str,
    document_id: &str,
) -> Result<Option<Vec<(String, LoroValue)>>, LiteError> {
    let mut state: Option<BTreeMap<String, LoroValue>> = match base {
        Some(fields) => Some(fields.into_iter().collect()),
        None => {
            let first_is_patch = deltas
                .first()
                .is_some_and(|d| matches!(d.local_intent, Some(PendingRowIntent::Patch { .. })));
            if first_is_patch {
                current_local.and_then(loro_value_to_map)
            } else {
                None
            }
        }
    };

    for delta in deltas {
        match &delta.local_intent {
            Some(PendingRowIntent::Create { fields }) => {
                let mut map = state.unwrap_or_default();
                for (k, v) in fields {
                    map.insert(k.clone(), crate::nodedb::convert::value_to_loro(v)?);
                }
                state = Some(map);
            }
            Some(PendingRowIntent::Patch {
                set_fields,
                removed_fields,
            }) => {
                let mut map = state.unwrap_or_default();
                for k in removed_fields {
                    map.remove(k);
                }
                for (k, v) in set_fields {
                    map.insert(k.clone(), crate::nodedb::convert::value_to_loro(v)?);
                }
                state = Some(map);
            }
            Some(PendingRowIntent::Delete) => {
                state = None;
            }
            None if delta.interval_only => {}
            None => {
                // Legacy persisted PendingDelta without local_intent: recover
                // its post-image by importing into a scratch CrdtState.
                if !delta.delta_bytes.is_empty() {
                    let scratch = CrdtState::new(0x4C45_4741_4359_0001)
                        .map_err(|e| LiteError::crdt("legacy pending intent scratch", e))?;
                    if scratch
                        .import_tracked(collection, &delta.delta_bytes)
                        .outcome
                        .is_ok()
                    {
                        state = scratch
                            .read_row_deep(collection, document_id)
                            .as_ref()
                            .and_then(loro_value_to_map);
                    }
                }
            }
        }
    }

    Ok(state.map(|map| map.into_iter().collect()))
}

/// Fork-checked import of remote Loro bytes into `sync_state`.
///
/// - Returns `Ok(true)` if the bytes imported cleanly with no missing causal
///   dependencies (and are now applied to `sync_state`).
/// - Returns `Ok(false)` if Loro reported pending dependencies; the fork is
///   discarded so `sync_state` is never poisoned with unmet deps.
/// - Returns `Err(_)` on malformed/corrupt bytes (fail-closed).
///
/// Because `bytes` contain only remote peers' op IDs, Lite's own
/// `collection_peer_id` counter is never advanced (preventing `#61`).
pub(crate) fn import_remote_crdt_into_sync_state(
    collection: &str,
    sync_state: &CrdtState,
    bytes: &[u8],
) -> Result<bool, LiteError> {
    if bytes.is_empty() {
        return Ok(false);
    }
    let fork = sync_state
        .fork_for_write()
        .map_err(|e| LiteError::crdt("fork sync_state for remote CRDT check", e))?;
    let tracked = fork.import_tracked(collection, bytes);
    match tracked.outcome {
        Ok(_) => {}
        Err(nodedb_crdt::CrdtError::ImportPendingDependencies) => {
            tracing::warn!(
                collection,
                "sync: remote CRDT bytes have pending causal dependencies; \
                 skipping sync_state import to keep local frontier clean"
            );
            return Ok(false);
        }
        Err(e) => {
            return Err(LiteError::crdt(
                "importing remote CRDT bytes into sync_state",
                e,
            ));
        }
    }
    sync_state
        .import_local(bytes)
        .map_err(|e| LiteError::crdt("applying checked remote CRDT bytes to sync_state", e))?;
    Ok(true)
}

fn loro_row_to_value_map(value: &LoroValue) -> Result<BTreeMap<String, Value>, LiteError> {
    let LoroValue::Map(map) = value else {
        return Ok(BTreeMap::new());
    };
    let mut out = BTreeMap::new();
    for (k, v) in map.iter() {
        out.insert(k.clone(), crate::nodedb::convert::loro_value_to_value(v)?);
    }
    Ok(out)
}

fn loro_value_to_map(value: &LoroValue) -> Option<BTreeMap<String, LoroValue>> {
    match value {
        LoroValue::Map(map) => Some(map.iter().map(|(k, v)| (k.clone(), v.clone())).collect()),
        _ => None,
    }
}

impl super::types::CrdtEngine {
    /// Fork-checked import of remote Loro bytes into `unit`'s `sync_state`
    /// without advancing Lite's own `collection_peer_id` counter.
    ///
    /// When `bytes` imports cleanly (no pending dependencies), `unit`'s
    /// `sync_state` is populated so `plan_prepared_persistence` commits it
    /// atomically alongside `states`.
    pub(crate) fn stage_remote_crdt_bytes(
        &self,
        unit: &mut super::prepared::PreparedCrdtUnit,
        bytes: &[u8],
    ) -> Result<bool, LiteError> {
        if self.local_only || bytes.is_empty() {
            return Ok(false);
        }
        self.check_unit_owner(unit)?;
        unit.check_valid()?;
        let collection = unit.collection.clone();
        let super::prepared::PreparedBacking::Crdt {
            state, sync_state, ..
        } = &mut unit.backing
        else {
            return Ok(false);
        };
        let target = match sync_state {
            Some(existing) => existing,
            None => {
                let forked = match self.sync_states.get(&collection) {
                    Some(cell) => cell
                        .fork_for_write()
                        .map_err(|error| LiteError::crdt("remote sync write fork", error))?,
                    None => CrdtState::new(Self::collection_peer_id(self.peer_id, &collection))
                        .map_err(|error| LiteError::crdt("remote sync write fork", error))?,
                };
                sync_state.insert(forked)
            }
        };
        let imported = import_remote_crdt_into_sync_state(&collection, target, bytes)?;
        if imported {
            // Also import the remote ops into the local view document so
            // subsequent local deltas authored in `sync_state` (whose causal
            // parents include these remote ops) import cleanly into `states`
            // without `ImportPendingDependencies`.
            let _ = import_remote_crdt_into_sync_state(&collection, state, bytes)?;
        } else if !self.sync_states.contains_key(&collection) {
            *sync_state = None;
        }
        Ok(imported)
    }

    /// Pending deltas matching `(collection, document_id)` in ascending
    /// `mutation_id` order.
    pub(crate) fn pending_for_row(
        &self,
        collection: &str,
        document_id: &str,
    ) -> Vec<&PendingDelta> {
        let mut out: Vec<&PendingDelta> = self
            .pending_deltas
            .iter()
            .filter(|d| d.collection == collection && d.document_id == document_id)
            .collect();
        out.sort_by_key(|d| d.mutation_id);
        out
    }

    /// Latest remote base image saved while local deltas for this row remain
    /// pending at Origin.
    pub(crate) fn pending_remote_base(
        &self,
        collection: &str,
        document_id: &str,
    ) -> Option<&RemoteBaseEntry> {
        self.pending_remote_bases
            .get(&(collection.to_owned(), document_id.to_owned()))
    }

    /// Record or replace the latest remote base image for a row with pending
    /// local deltas.
    pub(crate) fn set_pending_remote_base(
        &mut self,
        collection: &str,
        document_id: &str,
        fields: Option<Vec<(String, LoroValue)>>,
        valid_interval: (i64, i64),
    ) {
        self.pending_remote_bases.insert(
            (collection.to_owned(), document_id.to_owned()),
            RemoteBaseEntry {
                fields,
                valid_interval,
            },
        );
    }

    /// Remove any stale remote base entry for a row with no pending deltas.
    pub(crate) fn clear_pending_remote_base(&mut self, collection: &str, document_id: &str) {
        self.pending_remote_bases
            .remove(&(collection.to_owned(), document_id.to_owned()));
    }

    /// Merge an incoming remote row post-image (or tombstone) with any pending
    /// local deltas for `(collection, document_id)`, recording the remote base
    /// for repeated pushes and subsequent `reject_delta` rollbacks.
    ///
    /// Returns `(effective_view_fields, preserved_local_valid_interval)`.
    pub(crate) fn merge_remote_with_pending(
        &mut self,
        collection: &str,
        document_id: &str,
        remote_fields: Option<Vec<(String, LoroValue)>>,
        remote_interval: (i64, i64),
    ) -> Result<MergedRemoteView, LiteError> {
        let pending = self.pending_for_row(collection, document_id);
        if pending.is_empty() {
            self.clear_pending_remote_base(collection, document_id);
            return Ok((remote_fields, None));
        }
        let current_local = self.read_document(collection, document_id);
        let folded = fold_pending_onto_base(
            remote_fields.clone(),
            current_local.as_ref(),
            &pending,
            collection,
            document_id,
        )?;
        let local_interval = pending.iter().rev().find_map(|d| {
            d.valid_from_ms
                .map(|from| (from, d.valid_until_ms.unwrap_or(i64::MAX)))
        });
        self.set_pending_remote_base(collection, document_id, remote_fields, remote_interval);
        Ok((folded, local_interval))
    }
}
