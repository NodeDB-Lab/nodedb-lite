// SPDX-License-Identifier: BUSL-1.1

//! Private native candidates and collection content exclusion.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use loro::LoroValue;
use nodedb_crdt::CrdtState;
use nodedb_mem::{EngineId, ReservationToken, ScopedMemory};

use crate::error::LiteError;

use super::row_write::CrdtUnitWrite;
use super::types::{CrdtEngine, PendingDelta};

/// The order of every row touch of every candidate in this process.
static TOUCHES: AtomicU64 = AtomicU64::new(0);

/// The current touch mark. Every row touch staged after it carries a
/// greater mark.
pub(crate) fn touch_mark() -> u64 {
    TOUCHES.load(Ordering::SeqCst)
}

fn next_touch() -> u64 {
    TOUCHES.fetch_add(1, Ordering::SeqCst).saturating_add(1)
}

/// An unpublished native collection fork. Dropping it releases content exclusion.
#[must_use]
pub struct PreparedCrdtUnit {
    pub(super) collection: String,
    pub(super) state: CrdtState,
    pub(super) sync_state: Option<CrdtState>,
    pub(super) lease: Arc<()>,
    pub(super) memory: ScopedMemory,
    pub(super) reservations: Vec<ReservationToken>,
    pub(super) rows: BTreeMap<String, Option<LoroValue>>,
    /// The touch mark of the last staged write of each touched row.
    pub(super) touched_at: BTreeMap<String, u64>,
    pub(super) pending: Vec<PendingDelta>,
    pub(super) live_ids: BTreeSet<String>,
    pub(super) sync: bool,
    pub(super) valid: bool,
    /// Operation count of a fork rebuilt from current values.
    pub(super) fresh_ops: Option<i32>,
}

impl PreparedCrdtUnit {
    /// Collection whose native state this candidate owns.
    pub fn collection(&self) -> &str {
        &self.collection
    }

    /// Whether this candidate publishes new records to outbound channels.
    /// Always false in local-only mode.
    pub(crate) fn sync_enabled(&self) -> bool {
        self.sync
    }

    /// IDs touched by preparation, including deleted rows.
    pub fn changed_ids(&self) -> impl Iterator<Item = &str> {
        self.rows.keys().map(String::as_str)
    }

    /// Read the candidate's final deep image of a touched row.
    pub fn read_deep(&self, id: &str) -> Option<&LoroValue> {
        self.rows.get(id).and_then(Option::as_ref)
    }

    /// Private outbound deltas, in native operation order.
    pub fn pending_deltas(&self) -> &[PendingDelta] {
        if self.sync { &self.pending } else { &[] }
    }

    /// Number of private outbound deltas staged so far.
    pub(crate) fn pending_len(&self) -> usize {
        self.pending.len()
    }

    /// Name the valid interval `[from_ms, until_ms)` on every outbound delta
    /// staged from position `start` on. Each delta covers one row write, so
    /// a write that names an interval never shares a delta with another.
    pub(crate) fn name_valid_time_from(
        &mut self,
        start: usize,
        valid_from_ms: i64,
        valid_until_ms: Option<i64>,
    ) {
        for delta in self.pending.iter_mut().skip(start) {
            delta.valid_from_ms = Some(valid_from_ms);
            delta.valid_until_ms = valid_until_ms;
        }
    }

    /// Name `ordinal` as the history version every staged outbound delta
    /// recorded. A rollback of one of them reads the version before it.
    pub(crate) fn name_history_ordinal(&mut self, ordinal: i64) {
        for delta in &mut self.pending {
            delta.history_ordinal = Some(ordinal);
        }
    }

    pub(super) fn reserve(&mut self, bytes: usize) -> Result<(), LiteError> {
        let token = self.memory.reserve(bytes).map_err(|error| LiteError::Backpressure {
            detail: format!(
                "preparing CRDT collection '{}' needs {bytes} bytes: {error}. Increase the CRDT memory budget",
                self.collection
            ),
        })?;
        self.reservations.push(token);
        Ok(())
    }

    /// Record row `id` as touched, with its fork postimage and live-id membership.
    pub(super) fn track_row(&mut self, id: String) -> Result<(), LiteError> {
        let body = self.state.read_row_deep(&self.collection, &id);
        let bytes = body.as_ref().map_or(0, encoded_value_estimate);
        self.reserve(bytes.saturating_add(id.len()).saturating_add(256))?;
        if body.is_some() {
            self.live_ids.insert(id.clone());
        } else {
            self.live_ids.remove(&id);
        }
        self.touched_at.insert(id.clone(), next_touch());
        self.rows.insert(id, body);
        Ok(())
    }

    /// Whether a write staged after touch mark `mark` touched row `id`.
    pub(crate) fn touched_after(&self, id: &str, mark: u64) -> bool {
        self.touched_at.get(id).is_some_and(|at| *at > mark)
    }

    pub(super) fn check_valid(&self) -> Result<(), LiteError> {
        if self.valid {
            Ok(())
        } else {
            Err(LiteError::BadRequest {
                detail: format!(
                    "CRDT candidate '{}' contains an incomplete preparation. Discard the candidate and prepare again",
                    self.collection
                ),
            })
        }
    }
}

impl CrdtEngine {
    pub(in crate::engine::crdt) fn collection_is_prepared(&self, collection: &str) -> bool {
        self.preparation_leases
            .get(collection)
            .is_some_and(|lease| lease.strong_count() != 0)
    }

    pub(in crate::engine::crdt) fn check_preparation_lease(
        &self,
        collection: &str,
    ) -> Result<(), LiteError> {
        if self.collection_is_prepared(collection) {
            return Err(LiteError::Backpressure {
                detail: format!(
                    "CRDT collection '{collection}' has a prepared write. Retry after its publication or discard"
                ),
            });
        }
        Ok(())
    }

    pub(super) fn check_all_preparation_leases(&self) -> Result<(), LiteError> {
        for collection in self.preparation_leases.keys() {
            self.check_preparation_lease(collection)?;
        }
        Ok(())
    }

    /// Fork once, then apply rows without modifying authoritative content or indexes.
    /// Memory uses the native encoded-size estimate, including its approximation.
    ///
    /// `sync` is the caller's sync decision for the rows. Local-only mode
    /// overrides it: such a candidate stages and queues no delta.
    pub fn prepare_unit(
        &mut self,
        collection: &str,
        rows: &[(&str, CrdtUnitWrite<'_>)],
        sync: bool,
        memory: ScopedMemory,
    ) -> Result<PreparedCrdtUnit, LiteError> {
        self.preparation_leases
            .retain(|_, lease| lease.strong_count() != 0);
        self.check_preparation_lease(collection)?;
        // A local-only document past its history bound is rebuilt before
        // the fork, so the fork starts from current values.
        self.bound_local_history(collection);
        if memory.engine() != EngineId::Crdt {
            return Err(LiteError::BadRequest {
                detail: "CRDT preparation requires EngineId::Crdt memory. Pass CRDT-scoped memory"
                    .into(),
            });
        }
        let effective_sync = sync && !self.local_only;
        let view_bytes = self
            .states
            .get(collection)
            .map_or(0, |cell| cell.estimated_memory_bytes());
        let sync_bytes = if effective_sync {
            self.sync_states
                .get(collection)
                .map_or(0, |cell| cell.estimated_memory_bytes())
        } else {
            0
        };
        let bytes = view_bytes.saturating_add(sync_bytes).max(1024);
        let bytes = bytes.saturating_add(self.live_ids.get(collection).map_or(0, |ids| {
            ids.iter().fold(0usize, |bytes, id| {
                bytes
                    .saturating_add(id.len())
                    .saturating_add(super::live_ids::TREE_ENTRY_BYTES)
            })
        }));
        // Reserve before the native fork allocates its private document.
        let reservation = memory.reserve(bytes).map_err(|error| LiteError::Backpressure {
            detail: format!(
                "forking CRDT collection '{collection}' needs approximately {bytes} bytes: {error}. Increase the CRDT memory budget"
            ),
        })?;
        let state = match self.states.get(collection) {
            Some(state) => {
                let mut forked = state
                    .fork_for_write()
                    .map_err(|error| LiteError::crdt("native write fork", error))?;
                if !self.local_only {
                    let local_peer = Self::local_only_peer_id(self.peer_id, collection);
                    if forked.peer_id() != local_peer {
                        forked
                            .set_peer_id(local_peer)
                            .map_err(|error| LiteError::crdt("native view peer_id", error))?;
                    }
                }
                forked
            }
            None => {
                let peer_id = if self.local_only {
                    Self::collection_peer_id(self.peer_id, collection)
                } else {
                    Self::local_only_peer_id(self.peer_id, collection)
                };
                CrdtState::new(peer_id)
                    .map_err(|error| LiteError::crdt("native write fork", error))?
            }
        };
        let sync_state = if effective_sync {
            Some(match self.sync_states.get(collection) {
                Some(state) => state
                    .fork_for_write()
                    .map_err(|error| LiteError::crdt("native sync write fork", error))?,
                None => CrdtState::new(Self::collection_peer_id(self.peer_id, collection))
                    .map_err(|error| LiteError::crdt("native sync write fork", error))?,
            })
        } else {
            None
        };
        let lease = Arc::new(());
        self.preparation_leases
            .insert(collection.to_owned(), Arc::downgrade(&lease));
        let mut unit = PreparedCrdtUnit {
            collection: collection.to_owned(),
            state,
            sync_state,
            lease,
            memory,
            reservations: vec![reservation],
            rows: BTreeMap::new(),
            touched_at: BTreeMap::new(),
            pending: Vec::new(),
            live_ids: self.live_ids.get(collection).cloned().unwrap_or_default(),
            sync: effective_sync,
            valid: true,
            fresh_ops: None,
        };
        self.extend_prepared_unit(&mut unit, rows)?;
        Ok(unit)
    }

    /// Apply another group to the same fork, retaining every earlier operation.
    /// An error invalidates the candidate. Drop it before retrying.
    pub fn extend_prepared_unit(
        &mut self,
        unit: &mut PreparedCrdtUnit,
        rows: &[(&str, CrdtUnitWrite<'_>)],
    ) -> Result<(), LiteError> {
        self.check_unit_owner(unit)?;
        unit.check_valid()?;
        // A reserved field refuses the group before the fork changes, so the
        // candidate stays valid.
        for &(_, write) in rows {
            match write {
                CrdtUnitWrite::Upsert(fields) | CrdtUnitWrite::SetFields(fields) => {
                    super::reserved_fields::refuse_reserved_fields(&unit.collection, fields)?;
                }
                CrdtUnitWrite::RemoveFields(_) | CrdtUnitWrite::Delete => {}
            }
        }
        unit.valid = false;
        for &(id, write) in rows {
            let input_bytes = match write {
                CrdtUnitWrite::Upsert(fields) | CrdtUnitWrite::SetFields(fields) => {
                    fields.iter().fold(0usize, |bytes, (name, value)| {
                        bytes
                            .saturating_add(name.len())
                            .saturating_add(encoded_value_estimate(value))
                    })
                }
                CrdtUnitWrite::RemoveFields(fields) => fields
                    .iter()
                    .fold(0usize, |bytes, name| bytes.saturating_add(name.len())),
                CrdtUnitWrite::Delete => 0,
            };
            unit.reserve(input_bytes.saturating_mul(4).saturating_add(512))?;
            if unit.sync {
                let target = unit
                    .sync_state
                    .as_ref()
                    .ok_or_else(|| LiteError::BadRequest {
                        detail: format!(
                            "CRDT candidate '{}' is missing its sync-authoring state",
                            unit.collection
                        ),
                    })?;
                let before = target.local_op_counter();
                match write {
                    CrdtUnitWrite::Upsert(fields) => target.upsert(&unit.collection, id, fields),
                    CrdtUnitWrite::SetFields(fields) => {
                        target.set_fields(&unit.collection, id, fields)
                    }
                    CrdtUnitWrite::RemoveFields(fields) => target
                        .remove_fields(&unit.collection, id, fields)
                        .map(|_| ()),
                    CrdtUnitWrite::Delete => target.delete(&unit.collection, id),
                }
                .map_err(|error| LiteError::crdt("prepared row mutation", error))?;
                let after = target.local_op_counter();
                self.stage_local_range(unit, id, before, after, "prepared row delta export")?;
            } else {
                match write {
                    CrdtUnitWrite::Upsert(fields) => {
                        unit.state.upsert(&unit.collection, id, fields)
                    }
                    CrdtUnitWrite::SetFields(fields) => {
                        unit.state.set_fields(&unit.collection, id, fields)
                    }
                    CrdtUnitWrite::RemoveFields(fields) => unit
                        .state
                        .remove_fields(&unit.collection, id, fields)
                        .map(|_| ()),
                    CrdtUnitWrite::Delete => unit.state.delete(&unit.collection, id),
                }
                .map_err(|error| LiteError::crdt("prepared row mutation", error))?;
            }
            unit.track_row(id.to_owned())?;
        }
        unit.valid = true;
        Ok(())
    }

    /// Stage the fork's own operations in `[before, after)` as one outbound
    /// delta of row `id`. A candidate that publishes nothing to Origin, or
    /// an empty range, stages nothing.
    pub(super) fn stage_local_range(
        &self,
        unit: &mut PreparedCrdtUnit,
        id: &str,
        before: i32,
        after: i32,
        what: &str,
    ) -> Result<(), LiteError> {
        if !unit.sync || after == before {
            return Ok(());
        }
        let sync_state = unit
            .sync_state
            .as_ref()
            .ok_or_else(|| LiteError::BadRequest {
                detail: format!(
                    "CRDT candidate '{}' is missing its sync-authoring state",
                    unit.collection
                ),
            })?;
        let bytes = sync_state
            .export_local_range(before, after)
            .map_err(|error| LiteError::crdt(what, error))?;
        if bytes.is_empty() {
            return Ok(());
        }
        unit.reserve(
            bytes
                .len()
                .saturating_mul(2)
                .saturating_add(id.len())
                .saturating_add(128),
        )?;
        unit.state
            .import_local(&bytes)
            .map_err(|error| LiteError::crdt("importing sync delta into local view", error))?;
        unit.pending.push(PendingDelta {
            mutation_id: self.next_mutation_id.fetch_add(1, Ordering::Relaxed),
            collection: unit.collection.clone(),
            document_id: id.to_owned(),
            delta_bytes: bytes,
            seq: 0,
            valid_from_ms: None,
            valid_until_ms: None,
            interval_only: false,
            history_ordinal: None,
        });
        Ok(())
    }

    pub(super) fn check_unit_owner(&self, unit: &PreparedCrdtUnit) -> Result<(), LiteError> {
        if self
            .preparation_leases
            .get(&unit.collection)
            .is_some_and(|lease| lease.ptr_eq(&Arc::downgrade(&unit.lease)))
        {
            return Ok(());
        }
        Err(LiteError::BadRequest {
            detail: format!(
                "CRDT candidate '{}' belongs to another engine. Use its preparing engine",
                unit.collection
            ),
        })
    }
}

// Encoded-size proxy. Container identity stays native and requires no JSON conversion.
pub(super) fn encoded_value_estimate(value: &LoroValue) -> usize {
    match value {
        LoroValue::Null | LoroValue::Bool(_) => 1,
        LoroValue::I64(_) | LoroValue::Double(_) => 9,
        LoroValue::String(value) => value.len().saturating_add(5),
        LoroValue::Binary(value) => value.len().saturating_add(5),
        LoroValue::Container(_) => 32,
        LoroValue::List(values) => values.iter().fold(5usize, |bytes, value| {
            bytes.saturating_add(encoded_value_estimate(value))
        }),
        LoroValue::Map(values) => values.iter().fold(5usize, |bytes, (key, value)| {
            bytes
                .saturating_add(key.len())
                .saturating_add(5)
                .saturating_add(encoded_value_estimate(value))
        }),
    }
}

#[cfg(test)]
#[path = "prepared_tests.rs"]
mod tests;
