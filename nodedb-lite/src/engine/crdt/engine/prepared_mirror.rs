// SPDX-License-Identifier: Apache-2.0

//! Keep `states` and `sync_states` aligned when a local write touches a row
//! that previously arrived via `apply_remote_row` / `ShapeSnapshot` (`states`
//! only), without inserting unsent remote operations into `sync_states`.

use loro::LoroValue;
use nodedb_crdt::CrdtState;

use super::super::row_write::CrdtUnitWrite;
use crate::error::LiteError;

/// Apply `write` to `sync_state`, seeding untouched fields from `state` when
/// `id` exists only in the view (`states`) and not yet in `sync_state`.
pub(super) fn apply_to_sync_state(
    state: &CrdtState,
    sync_state: &CrdtState,
    collection: &str,
    id: &str,
    write: CrdtUnitWrite<'_>,
) -> Result<(), LiteError> {
    let view_only = !sync_state.row_exists(collection, id);
    if view_only && let Some(LoroValue::Map(existing)) = state.read_row_deep(collection, id) {
        match write {
            CrdtUnitWrite::SetFields(patch) => {
                let mut merged: Vec<(String, LoroValue)> = existing
                    .iter()
                    .map(|(k, v)| (k.clone(), v.clone()))
                    .collect();
                for (name, value) in patch {
                    if let Some((_, slot)) = merged.iter_mut().find(|(k, _)| k == name) {
                        *slot = value.clone();
                    } else {
                        merged.push(((*name).to_owned(), value.clone()));
                    }
                }
                let refs: Vec<(&str, LoroValue)> = merged
                    .iter()
                    .map(|(k, v)| (k.as_str(), v.clone()))
                    .collect();
                return sync_state
                    .upsert(collection, id, &refs)
                    .map_err(|error| LiteError::crdt("prepared row mutation", error));
            }
            CrdtUnitWrite::RemoveFields(names) => {
                let remaining: Vec<(&str, LoroValue)> = existing
                    .iter()
                    .filter(|(k, _)| !names.contains(&k.as_str()))
                    .map(|(k, v)| (k.as_str(), v.clone()))
                    .collect();
                return sync_state
                    .upsert(collection, id, &remaining)
                    .map_err(|error| LiteError::crdt("prepared row mutation", error));
            }
            CrdtUnitWrite::Upsert(_) | CrdtUnitWrite::Delete => {}
        }
    }
    match write {
        CrdtUnitWrite::Upsert(fields) => sync_state.upsert(collection, id, fields),
        CrdtUnitWrite::SetFields(fields) => sync_state.set_fields(collection, id, fields),
        CrdtUnitWrite::RemoveFields(fields) => {
            sync_state.remove_fields(collection, id, fields).map(|_| ())
        }
        CrdtUnitWrite::Delete => sync_state.delete(collection, id),
    }
    .map_err(|error| LiteError::crdt("prepared row mutation", error))
}

/// If `state.import_local` kept an older `local_only_peer_id` container for
/// `id` via LWW tie-break, mirror `sync_state`'s post-image into `state` under
/// `local_only_peer_id` without touching `sync_state` or outbound deltas.
pub(super) fn mirror_if_view_diverged(
    state: &CrdtState,
    sync_state: &CrdtState,
    collection: &str,
    id: &str,
) -> Result<(), LiteError> {
    let expected = sync_state.read_row_deep(collection, id);
    let actual = state.read_row_deep(collection, id);
    if actual == expected {
        return Ok(());
    }
    match expected {
        Some(LoroValue::Map(map)) => {
            let refs: Vec<(&str, LoroValue)> =
                map.iter().map(|(k, v)| (k.as_str(), v.clone())).collect();
            state
                .upsert(collection, id, &refs)
                .map_err(|error| LiteError::crdt("mirroring sync write into local view", error))
        }
        Some(_) => Ok(()),
        None => state
            .delete(collection, id)
            .map_err(|error| LiteError::crdt("mirroring sync delete into local view", error)),
    }
}
