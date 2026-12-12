// SPDX-License-Identifier: Apache-2.0

//! Conservative retained-index leases survive retraction and move with publication.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use nodedb_mem::{MemoryGovernor, ReservationToken};
use nodedb_types::Surrogate;

use super::stamp::TextStamp;
use crate::engine::fts::FtsIndexKey;
use crate::engine::fts::LiteFtsIndex;
use crate::error::LiteError;

#[path = "retained_cost.rs"]
mod cost;

pub(super) use cost::{
    DENSE_SLOT_BYTES, history_bytes_by_surrogate, history_bytes_in, history_bytes_of,
    reserve_history_bytes,
};
#[cfg(test)]
pub(super) use cost::{ROW_METADATA_BYTES, posting_cost};
use cost::{
    estimate_row, live_footprint, max_surrogate_slot_after_removal, memory, memtable_row_bytes,
    overflow, projected_live_bytes, reserve_base_bytes, reserve_write_bytes,
};

/// One ended version keeping a reservation until its ending ordinal is purged.
struct HistoryEntry {
    surrogate: u32,
    _memory: Option<ReservationToken>,
}

#[derive(Default)]
pub(super) struct RetainedIndex {
    base: Option<ReservationToken>,
    live_token: Option<ReservationToken>,
    dense_slots: usize,
    row_estimated_bytes: HashMap<u32, usize>,
    row_bytes_sum: usize,
    /// Kept ended versions by ending ordinal (for bitemporal collections).
    kept_history: BTreeMap<i64, Vec<HistoryEntry>>,
    /// Transient ended versions by ending ordinal.
    transient: BTreeMap<i64, Vec<HistoryEntry>>,
}

/// The memory one prepared statement adds to a live index lease.
///
/// It reads the live lease for prior row estimates without copying them.
/// Publication reconciles the live lease down or up to match the exact post-write state.
#[derive(Default)]
pub(super) struct LeaseGrowth {
    base: Option<ReservationToken>,
    live_delta: Option<ReservationToken>,
    live_delta_bytes: usize,
    dense_slots: usize,
    rows: HashMap<u32, Option<usize>>,
    kept_history: Vec<(i64, HistoryEntry)>,
    transient: Vec<(i64, HistoryEntry)>,
}

impl LeaseGrowth {
    /// Growth over `live`, the index's live lease. `None` names an index the statement creates.
    pub(super) fn over(live: Option<&RetainedIndex>) -> Self {
        Self {
            dense_slots: live.map_or(0, |live| live.dense_slots),
            ..Self::default()
        }
    }

    /// Reserve the base of an index the statement creates.
    pub(super) fn reserve_base(
        &mut self,
        governor: Arc<MemoryGovernor>,
        key: &FtsIndexKey,
    ) -> Result<(), LiteError> {
        if self.base.is_none() {
            self.base = Some(reserve_base_bytes(governor, key)?);
        }
        Ok(())
    }

    /// Reserve `bytes` of history a staged retraction of `surrogate` at
    /// `stamp` ends. An unversioned stamp, or zero bytes, releases nothing new.
    pub(super) fn reserve_ended(
        &mut self,
        governor: Arc<MemoryGovernor>,
        key: &FtsIndexKey,
        surrogate: Surrogate,
        bytes: usize,
        stamp: TextStamp,
    ) -> Result<(), LiteError> {
        if !stamp.is_versioned() || bytes == 0 {
            return Ok(());
        }
        let token = reserve_history_bytes(governor, key, bytes)?;
        let entry = HistoryEntry {
            surrogate: surrogate.0,
            _memory: token,
        };
        if stamp.keep_history {
            self.kept_history.push((stamp.ordinal, entry));
        } else {
            self.transient.push((stamp.ordinal, entry));
        }
        Ok(())
    }

    /// Record that `surrogate` leaves the live index so `absorb` releases its bytes.
    pub(super) fn reserve_retract(&mut self, surrogate: Surrogate) {
        self.rows.insert(surrogate.0, None);
    }

    /// Reserve any live growth a staged write of `tokens` as `surrogate` adds over `live`.
    pub(super) fn reserve_write(
        &mut self,
        live: Option<&RetainedIndex>,
        governor: Arc<MemoryGovernor>,
        key: &FtsIndexKey,
        surrogate: Surrogate,
        tokens: &[String],
    ) -> Result<(), LiteError> {
        let row = estimate_row(key, tokens)?;
        if row == 0 {
            self.reserve_retract(surrogate);
            return Ok(());
        }
        let next_slots = self.dense_slots.max(surrogate.0 as usize + 1);
        let projected = projected_live_bytes(
            live.map_or(0, |live| live.row_bytes_sum),
            live.map(|live| &live.row_estimated_bytes),
            next_slots,
            &self.rows,
            Some((surrogate.0, row)),
            key,
        )?;
        let reserved = live
            .map_or(0, RetainedIndex::live_bytes)
            .saturating_add(self.live_delta_bytes);
        if projected > reserved {
            let extra = projected - reserved;
            let extra_token = reserve_write_bytes(Arc::clone(&governor), key, extra)?;
            let new_delta = self
                .live_delta_bytes
                .checked_add(extra)
                .ok_or_else(|| overflow(key))?;
            if self.live_delta_bytes == 0 {
                self.live_delta = Some(extra_token);
            } else {
                let consolidated = memory(governor).charge(new_delta);
                self.live_delta = Some(consolidated);
                drop(extra_token);
            }
            self.live_delta_bytes = new_delta;
        }
        self.dense_slots = next_slots;
        self.rows.insert(surrogate.0, Some(row));
        Ok(())
    }
}

impl RetainedIndex {
    fn live_bytes(&self) -> usize {
        self.live_token.as_ref().map_or(0, ReservationToken::size)
    }

    fn reconcile_live_token(
        &mut self,
        governor: Arc<MemoryGovernor>,
        key: &FtsIndexKey,
        new_bytes: usize,
    ) -> Result<(), LiteError> {
        let old_bytes = self.live_bytes();
        if new_bytes == old_bytes {
            return Ok(());
        }
        if new_bytes < old_bytes {
            self.live_token = (new_bytes > 0).then(|| memory(governor).charge(new_bytes));
            return Ok(());
        }
        let delta = new_bytes - old_bytes;
        if old_bytes == 0 {
            self.live_token = Some(reserve_write_bytes(governor, key, new_bytes)?);
        } else {
            let delta_token = reserve_write_bytes(Arc::clone(&governor), key, delta)?;
            let consolidated = memory(governor).charge(new_bytes);
            self.live_token = Some(consolidated);
            drop(delta_token);
        }
        Ok(())
    }

    /// A live lease made of `growth` alone, for an index the statement created.
    pub(super) fn from_growth(
        growth: LeaseGrowth,
        governor: Arc<MemoryGovernor>,
        key: &FtsIndexKey,
    ) -> Result<Self, LiteError> {
        let mut lease = Self::default();
        lease.absorb(growth, governor, key)?;
        Ok(lease)
    }

    /// Fold a published statement's growth into this live lease and shrink-reconcile if smaller.
    pub(super) fn absorb(
        &mut self,
        growth: LeaseGrowth,
        governor: Arc<MemoryGovernor>,
        key: &FtsIndexKey,
    ) -> Result<(), LiteError> {
        let LeaseGrowth {
            base,
            live_delta,
            live_delta_bytes: _,
            dense_slots,
            rows,
            kept_history,
            transient,
        } = growth;
        if self.base.is_none() {
            self.base = base;
        }
        for (ordinal, entry) in kept_history {
            self.kept_history.entry(ordinal).or_default().push(entry);
        }
        for (ordinal, entry) in transient {
            self.transient.entry(ordinal).or_default().push(entry);
        }
        let mut next_slots = self.dense_slots.max(dense_slots);
        let mut removed_top = false;
        for (surrogate, next_opt) in rows {
            let prev = self
                .row_estimated_bytes
                .get(&surrogate)
                .copied()
                .unwrap_or(0);
            let next = next_opt.unwrap_or(0);
            self.row_bytes_sum = self
                .row_bytes_sum
                .checked_sub(prev)
                .and_then(|s| s.checked_add(next))
                .ok_or_else(|| overflow(key))?;
            if next > 0 {
                self.row_estimated_bytes.insert(surrogate, next);
            } else {
                self.row_estimated_bytes.remove(&surrogate);
                if surrogate as usize + 1 >= next_slots {
                    removed_top = true;
                }
            }
        }
        if removed_top {
            next_slots = self
                .row_estimated_bytes
                .keys()
                .max()
                .map_or(0, |id| *id as usize + 1);
        }
        self.dense_slots = next_slots;
        let target_live = live_footprint(key, self.dense_slots, self.row_bytes_sum)?;
        if target_live == 0 {
            self.live_token = None;
        } else if target_live != self.live_bytes() {
            self.live_token = Some(memory(governor).charge(target_live));
        }
        drop(live_delta);
        Ok(())
    }

    pub(super) fn reserve_history(
        &mut self,
        governor: Arc<MemoryGovernor>,
        key: &FtsIndexKey,
        index: &LiteFtsIndex,
        surrogate: Surrogate,
        ordinal: i64,
    ) -> Result<(), LiteError> {
        let bytes = history_bytes_in(key, index, surrogate);
        self.reserve_ended_bytes(governor, key, surrogate, bytes, TextStamp::kept(ordinal))
    }

    pub(super) fn reserve_ended_bytes(
        &mut self,
        governor: Arc<MemoryGovernor>,
        key: &FtsIndexKey,
        surrogate: Surrogate,
        bytes: usize,
        stamp: TextStamp,
    ) -> Result<(), LiteError> {
        if !stamp.is_versioned() || bytes == 0 {
            return Ok(());
        }
        let token = reserve_history_bytes(governor, key, bytes)?;
        let entry = HistoryEntry {
            surrogate: surrogate.0,
            _memory: token,
        };
        if stamp.keep_history {
            self.kept_history
                .entry(stamp.ordinal)
                .or_default()
                .push(entry);
        } else {
            self.transient.entry(stamp.ordinal).or_default().push(entry);
        }
        Ok(())
    }

    pub(super) fn record_ended_token(
        &mut self,
        surrogate: Surrogate,
        stamp: TextStamp,
        token: Option<ReservationToken>,
    ) {
        if !stamp.is_versioned() || token.is_none() {
            return;
        }
        let entry = HistoryEntry {
            surrogate: surrogate.0,
            _memory: token,
        };
        if stamp.keep_history {
            self.kept_history
                .entry(stamp.ordinal)
                .or_default()
                .push(entry);
        } else {
            self.transient.entry(stamp.ordinal).or_default().push(entry);
        }
    }

    /// Take every transient ended version ended at or below `horizon`, and
    /// release its memory. Returns each version as `(surrogate, ending ordinal)`.
    pub(super) fn take_transient_through(&mut self, horizon: i64) -> Vec<(u32, i64)> {
        let kept = match horizon.checked_add(1) {
            Some(above) => self.transient.split_off(&above),
            None => BTreeMap::new(),
        };
        let taken = std::mem::replace(&mut self.transient, kept);
        taken
            .into_iter()
            .flat_map(|(ordinal, ends)| ends.into_iter().map(move |end| (end.surrogate, ordinal)))
            .collect()
    }

    /// Drop every kept history entry ended at or below `horizon`, releasing its memory.
    pub(super) fn release_kept_through(&mut self, horizon: i64) {
        let kept = match horizon.checked_add(1) {
            Some(above) => self.kept_history.split_off(&above),
            None => BTreeMap::new(),
        };
        self.kept_history = kept;
    }

    /// Whether any transient ended versions remain held behind a snapshot pin.
    pub(super) fn has_transient(&self) -> bool {
        !self.transient.is_empty()
    }

    /// Release all live and history memory held for `surrogate`.
    pub(super) fn purge_surrogate(
        &mut self,
        governor: Arc<MemoryGovernor>,
        key: &FtsIndexKey,
        surrogate: Surrogate,
    ) {
        self.release_live(governor, key, surrogate);
        for entries in self.kept_history.values_mut() {
            entries.retain(|entry| entry.surrogate != surrogate.0);
        }
        self.kept_history.retain(|_, entries| !entries.is_empty());
        for entries in self.transient.values_mut() {
            entries.retain(|entry| entry.surrogate != surrogate.0);
        }
        self.transient.retain(|_, entries| !entries.is_empty());
    }

    /// Release only the live slot/row reservation held for `surrogate`.
    pub(super) fn release_live(
        &mut self,
        governor: Arc<MemoryGovernor>,
        key: &FtsIndexKey,
        surrogate: Surrogate,
    ) {
        let Some(prev) = self.row_estimated_bytes.remove(&surrogate.0) else {
            return;
        };
        self.row_bytes_sum = self.row_bytes_sum.saturating_sub(prev);
        if surrogate.0 as usize + 1 == self.dense_slots {
            self.dense_slots = self
                .row_estimated_bytes
                .keys()
                .max()
                .map_or(0, |id| *id as usize + 1);
        }
        let target = self
            .dense_slots
            .saturating_mul(DENSE_SLOT_BYTES)
            .saturating_add(self.row_bytes_sum);
        let _ = self.reconcile_live_token(governor, key, target);
    }

    /// Release every live row and slot reservation for a bulk clear while keeping `base` and history.
    pub(super) fn clear_live(&mut self) {
        self.dense_slots = 0;
        self.row_bytes_sum = 0;
        self.row_estimated_bytes.clear();
        self.live_token = None;
    }

    pub(super) fn reserve_base(
        &mut self,
        governor: Arc<MemoryGovernor>,
        key: &FtsIndexKey,
    ) -> Result<(), LiteError> {
        if self.base.is_none() {
            self.base = Some(reserve_base_bytes(governor, key)?);
        }
        Ok(())
    }

    pub(super) fn reserve_write(
        &mut self,
        governor: Arc<MemoryGovernor>,
        key: &FtsIndexKey,
        surrogate: Surrogate,
        tokens: &[String],
    ) -> Result<(), LiteError> {
        let new_row = estimate_row(key, tokens)?;
        if new_row == 0 {
            self.release_live(governor, key, surrogate);
            return Ok(());
        }
        let prev_row = self
            .row_estimated_bytes
            .get(&surrogate.0)
            .copied()
            .unwrap_or(0);
        let next_sum = self
            .row_bytes_sum
            .checked_sub(prev_row)
            .and_then(|s| s.checked_add(new_row))
            .ok_or_else(|| overflow(key))?;
        let next_slots = if new_row > 0 {
            self.dense_slots.max(surrogate.0 as usize + 1)
        } else if surrogate.0 as usize + 1 == self.dense_slots {
            max_surrogate_slot_after_removal(&self.row_estimated_bytes, surrogate.0)
        } else {
            self.dense_slots
        };
        let next_live = live_footprint(key, next_slots, next_sum)?;
        self.reconcile_live_token(governor, key, next_live)?;
        self.dense_slots = next_slots;
        self.row_bytes_sum = next_sum;
        self.row_estimated_bytes.insert(surrogate.0, new_row);
        Ok(())
    }

    pub(super) fn restored(
        governor: Arc<MemoryGovernor>,
        key: &FtsIndexKey,
        index: &LiteFtsIndex,
    ) -> Result<Self, LiteError> {
        let base_token = reserve_base_bytes(Arc::clone(&governor), key)?;
        let row_estimated_bytes = memtable_row_bytes(key, index)?;
        let row_bytes_sum = row_estimated_bytes
            .values()
            .try_fold(0usize, |sum, &bytes| sum.checked_add(bytes))
            .ok_or_else(|| overflow(key))?;
        // Dense slots run to this index's highest surrogate, as `reserve_write`
        // grows them, not to the store-wide surrogate counter.
        let dense_slots = row_estimated_bytes
            .keys()
            .max()
            .map_or(0, |surrogate| *surrogate as usize + 1);
        let live_bytes = live_footprint(key, dense_slots, row_bytes_sum)?;
        let live_token = if live_bytes > 0 {
            Some(reserve_write_bytes(governor, key, live_bytes)?)
        } else {
            None
        };
        Ok(Self {
            base: Some(base_token),
            live_token,
            dense_slots,
            row_estimated_bytes,
            row_bytes_sum,
            kept_history: BTreeMap::new(),
            transient: BTreeMap::new(),
        })
    }
}

#[cfg(test)]
#[path = "retained_tests.rs"]
mod tests;
