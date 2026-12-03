// SPDX-License-Identifier: Apache-2.0

//! Posting-level byte estimation and governor reservation primitives for [`super::RetainedIndex`].

use std::collections::HashMap;
use std::sync::Arc;

use nodedb_mem::{EngineId, MemoryGovernor, ReservationToken, ScopedMemory};
use nodedb_types::{DatabaseId, Surrogate, TenantId};

use crate::engine::fts::{FtsIndexKey, LiteFtsIndex};
use crate::error::LiteError;

pub(in crate::engine::fts::manager) const ROW_METADATA_BYTES: usize = 64;
pub(in crate::engine::fts::manager) const DENSE_SLOT_BYTES: usize = 8;
const BASE_OVERHEAD_BYTES: usize = 1024;
const ENDED_ROW_BYTES: usize = 512;

pub(super) fn memory(governor: Arc<MemoryGovernor>) -> ScopedMemory {
    ScopedMemory::new(
        governor,
        DatabaseId::new(0),
        TenantId::new(0),
        EngineId::Fts,
    )
}

pub(super) fn overflow(key: &FtsIndexKey) -> LiteError {
    LiteError::Backpressure {
        detail: format!(
            "retained full-text index '{key}' exceeds addressable memory. Reduce indexed fields or text"
        ),
    }
}

fn base_cost(key: &FtsIndexKey) -> Result<usize, LiteError> {
    key.name_bytes()
        .checked_mul(4)
        .and_then(|bytes| bytes.checked_add(BASE_OVERHEAD_BYTES))
        .ok_or_else(|| overflow(key))
}

/// Calibrated byte cost of one distinct `(term, doc)` posting in `nodedb-fts`.
pub(in crate::engine::fts::manager) fn posting_cost(term_len: usize, freq: usize) -> Option<usize> {
    if freq == 0 {
        return Some(0);
    }
    let extra_positions = freq.checked_sub(1)?.checked_mul(8)?;
    term_len
        .checked_mul(2)?
        .checked_add(64)?
        .checked_add(extra_positions)
}

fn accumulate_posting(sum: usize, term_len: usize, freq: usize) -> Option<usize> {
    if freq == 0 {
        return Some(sum);
    }
    sum.checked_add(posting_cost(term_len, freq)?)
}

fn finalize_row_bytes(postings_bytes: usize) -> Option<usize> {
    if postings_bytes == 0 {
        Some(0)
    } else {
        postings_bytes.checked_add(ROW_METADATA_BYTES)
    }
}

pub(super) fn estimate_row(key: &FtsIndexKey, tokens: &[String]) -> Result<usize, LiteError> {
    if tokens.is_empty() {
        return Ok(0);
    }
    let mut freqs: HashMap<&str, usize> = HashMap::with_capacity(tokens.len());
    for token in tokens {
        let count = freqs.entry(token.as_str()).or_default();
        *count = count.saturating_add(1);
    }
    freqs
        .into_iter()
        .try_fold(0usize, |sum, (term, freq)| {
            accumulate_posting(sum, term.len(), freq)
        })
        .and_then(finalize_row_bytes)
        .ok_or_else(|| overflow(key))
}

pub(super) fn live_footprint(
    key: &FtsIndexKey,
    dense_slots: usize,
    row_bytes_sum: usize,
) -> Result<usize, LiteError> {
    dense_slots
        .checked_mul(DENSE_SLOT_BYTES)
        .and_then(|slots| slots.checked_add(row_bytes_sum))
        .ok_or_else(|| overflow(key))
}

fn with_ended_row(bytes: usize) -> usize {
    if bytes == 0 {
        0
    } else {
        bytes.saturating_add(ENDED_ROW_BYTES)
    }
}

/// Collect per-surrogate row byte estimates across all postings of `key`.
fn scope_row_bytes(
    key: &FtsIndexKey,
    index: &LiteFtsIndex,
    filter: Option<Surrogate>,
    saturating: bool,
) -> Result<HashMap<u32, usize>, LiteError> {
    index
        .memtable()
        .with_scope_postings(0, 0, key.scope(), |postings| {
            let mut by_surrogate: HashMap<u32, usize> = HashMap::new();
            for (term, list) in postings {
                for posting in list {
                    if filter.is_some_and(|want| posting.doc_id != want) {
                        continue;
                    }
                    let freq = posting.positions.len().max(posting.term_freq as usize);
                    if freq == 0 {
                        continue;
                    }
                    let current = by_surrogate.entry(posting.doc_id.0).or_default();
                    *current = match accumulate_posting(*current, term.len(), freq) {
                        Some(next) => next,
                        None if saturating => usize::MAX,
                        None => return Err(overflow(key)),
                    };
                }
            }
            for bytes in by_surrogate.values_mut() {
                *bytes = match finalize_row_bytes(*bytes) {
                    Some(row) => row,
                    None if saturating => usize::MAX,
                    None => return Err(overflow(key)),
                };
            }
            Ok(by_surrogate)
        })
        .unwrap_or_else(|| Ok(HashMap::new()))
}

/// Live posting + row metadata byte estimates for every held document in `key`.
pub(super) fn memtable_row_bytes(
    key: &FtsIndexKey,
    index: &LiteFtsIndex,
) -> Result<HashMap<u32, usize>, LiteError> {
    scope_row_bytes(key, index, None, false)
}

/// Bytes the text `surrogate` holds in index `key` add to its history when they end.
pub(in crate::engine::fts::manager) fn history_bytes_in(
    key: &FtsIndexKey,
    index: &LiteFtsIndex,
    surrogate: Surrogate,
) -> usize {
    let rows = scope_row_bytes(key, index, Some(surrogate), true).unwrap_or_default();
    with_ended_row(rows.get(&surrogate.0).copied().unwrap_or(0))
}

/// [`history_bytes_in`] for every document `index` holds under `key`, from
/// one pass over the scope's postings.
pub(in crate::engine::fts::manager) fn history_bytes_by_surrogate(
    key: &FtsIndexKey,
    index: &LiteFtsIndex,
) -> HashMap<u32, usize> {
    let mut rows = scope_row_bytes(key, index, None, true).unwrap_or_default();
    for bytes in rows.values_mut() {
        *bytes = with_ended_row(*bytes);
    }
    rows
}

/// [`history_bytes_in`] for text a statement staged as `tokens`.
pub(in crate::engine::fts::manager) fn history_bytes_of(
    key: &FtsIndexKey,
    tokens: &[String],
) -> usize {
    let row = estimate_row(key, tokens).unwrap_or(usize::MAX);
    with_ended_row(row)
}

pub(in crate::engine::fts::manager) fn reserve_history_bytes(
    governor: Arc<MemoryGovernor>,
    key: &FtsIndexKey,
    bytes: usize,
) -> Result<Option<ReservationToken>, LiteError> {
    if bytes == 0 {
        return Ok(None);
    }
    memory(governor).reserve(bytes).map(Some).map_err(|error| LiteError::Backpressure {
        detail: format!("full-text history '{key}' needs {bytes} bytes: {error}. Increase the FTS budget or reduce indexed text"),
    })
}

pub(super) fn reserve_base_bytes(
    governor: Arc<MemoryGovernor>,
    key: &FtsIndexKey,
) -> Result<ReservationToken, LiteError> {
    let bytes = base_cost(key)?;
    memory(governor).reserve(bytes).map_err(|error| LiteError::Backpressure {
        detail: format!("retained full-text index '{key}': {error}. Increase the FTS budget or reduce indexed fields"),
    })
}

pub(super) fn reserve_write_bytes(
    governor: Arc<MemoryGovernor>,
    key: &FtsIndexKey,
    bytes: usize,
) -> Result<ReservationToken, LiteError> {
    memory(governor).reserve(bytes).map_err(|error| LiteError::Backpressure {
        detail: format!("retained full-text index '{key}' needs {bytes} bytes: {error}. Increase the FTS budget or reduce indexed text"),
    })
}

pub(super) fn max_surrogate_slot_after_removal(rows: &HashMap<u32, usize>, removed: u32) -> usize {
    rows.keys()
        .copied()
        .filter(|&id| id != removed)
        .max()
        .map_or(0, |id| id as usize + 1)
}

pub(super) fn projected_live_bytes(
    base_sum: usize,
    base_rows: Option<&HashMap<u32, usize>>,
    dense_slots: usize,
    staged_rows: &HashMap<u32, Option<usize>>,
    pending: Option<(u32, usize)>,
    key: &FtsIndexKey,
) -> Result<usize, LiteError> {
    let mut sum = base_sum;
    let mut apply = |surrogate: u32, next: usize| -> Result<(), LiteError> {
        let base = base_rows
            .and_then(|rows| rows.get(&surrogate).copied())
            .unwrap_or(0);
        sum = sum
            .checked_sub(base)
            .and_then(|s| s.checked_add(next))
            .ok_or_else(|| overflow(key))?;
        Ok(())
    };
    for (&surrogate, next) in staged_rows {
        if pending.is_some_and(|(id, _)| id == surrogate) {
            continue;
        }
        apply(surrogate, next.unwrap_or(0))?;
    }
    if let Some((surrogate, next)) = pending {
        apply(surrogate, next)?;
    }
    live_footprint(key, dense_slots, sum)
}
