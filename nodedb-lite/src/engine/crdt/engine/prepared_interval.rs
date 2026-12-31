// SPDX-License-Identifier: BUSL-1.1

//! Interval-only outbound deltas for row writes that change no field.
//!
//! Loro skips a value that is already set. A write that moves a row's valid
//! interval and leaves every field as it is stages no Loro operation. No
//! regular delta then tells Origin about the new interval. Such a row gets
//! an interval-only pending delta instead: no bytes, and the resolved bounds.

use std::sync::atomic::Ordering;

use crate::error::LiteError;

use super::prepared::PreparedCrdtUnit;
use super::types::{CrdtEngine, PendingDelta};

impl CrdtEngine {
    /// Queue an interval-only delta in `unit` for each live row of `ids`
    /// that has no outbound delta staged from position `start` on.
    ///
    /// `valid_from_ms` and `valid_until_ms` are the bounds the write resolved
    /// for the row. The caller names them only for a bitemporal row. A unit
    /// that publishes nothing to Origin queues nothing.
    pub(crate) fn stage_interval_only<'a>(
        &self,
        unit: &mut PreparedCrdtUnit,
        start: usize,
        ids: impl IntoIterator<Item = &'a str>,
        valid_from_ms: i64,
        valid_until_ms: Option<i64>,
    ) -> Result<(), LiteError> {
        self.check_unit_owner(unit)?;
        unit.check_valid()?;
        if !unit.sync {
            return Ok(());
        }
        for id in ids {
            let staged = unit
                .pending
                .iter()
                .skip(start)
                .any(|delta| delta.document_id == id);
            if staged || unit.read_deep(id).is_none() {
                continue;
            }
            unit.reserve(
                id.len()
                    .saturating_add(unit.collection.len())
                    .saturating_add(128),
            )?;
            unit.pending.push(PendingDelta {
                mutation_id: self.next_mutation_id.fetch_add(1, Ordering::Relaxed),
                collection: unit.collection.clone(),
                document_id: id.to_owned(),
                delta_bytes: Vec::new(),
                seq: 0,
                valid_from_ms: Some(valid_from_ms),
                valid_until_ms,
                interval_only: true,
                history_ordinal: None,
                local_intent: None,
            });
        }
        Ok(())
    }
}
