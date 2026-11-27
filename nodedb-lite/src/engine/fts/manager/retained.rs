// SPDX-License-Identifier: Apache-2.0

//! Conservative retained-index leases survive retraction and move with publication.

use crate::engine::fts::FtsIndexKey;
use crate::engine::fts::LiteFtsIndex;
use crate::error::LiteError;
use nodedb_mem::{EngineId, MemoryGovernor, ReservationToken, ScopedMemory};
use nodedb_types::{DatabaseId, Surrogate, TenantId};
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use super::stamp::TextStamp;

/// One ended version a write keeps only until the purge horizon passes it.
struct TransientEnd {
    surrogate: u32,
    /// The history bytes of the version. The purge that drops it releases them.
    _memory: Option<ReservationToken>,
}

#[derive(Default)]
pub(super) struct RetainedIndex {
    chunks: Vec<ReservationToken>,
    dense_slots: usize,
    row_estimated_bytes: HashMap<u32, usize>,
    /// Transient ended versions by the ordinal that ended them.
    transient: BTreeMap<i64, Vec<TransientEnd>>,
}

fn memory(governor: Arc<MemoryGovernor>) -> ScopedMemory {
    ScopedMemory::new(
        governor,
        DatabaseId::new(0),
        TenantId::new(0),
        EngineId::Fts,
    )
}

fn overflow(key: &FtsIndexKey) -> LiteError {
    LiteError::Backpressure {
        detail: format!(
            "retained full-text index '{key}' exceeds addressable memory. Reduce indexed fields or text"
        ),
    }
}

/// Bytes one token occurrence holds in index `key`: its scoped key and
/// posting, the normalized string, hash buckets, its position, and geometric
/// Vec capacity. Live writes and checkpoint restore both charge through it.
fn occurrence_cost(key_len: usize, term_len: usize) -> Option<usize> {
    let per_token = key_len.checked_add(5)?.checked_mul(2)?.checked_add(320)?;
    term_len.checked_mul(4)?.checked_add(per_token)
}

fn estimate_row(key: &FtsIndexKey, tokens: &[String]) -> Result<usize, LiteError> {
    tokens.iter().try_fold(0usize, |bytes, token| {
        occurrence_cost(key.name_bytes(), token.len())
            .and_then(|cost| bytes.checked_add(cost))
            .ok_or_else(|| overflow(key))
    })
}

/// Add the 512 bytes of the ended row to occurrence bytes. No occurrences add nothing.
fn with_ended_row(bytes: usize) -> usize {
    if bytes == 0 {
        0
    } else {
        bytes.saturating_add(512)
    }
}

/// Bytes the text `surrogate` holds in index `key` add to its history when they end.
///
/// Each occurrence costs as a live posting does, plus 512 bytes for the ended row.
/// A document `index` does not hold adds nothing.
pub(super) fn history_bytes_in(
    key: &FtsIndexKey,
    index: &LiteFtsIndex,
    surrogate: Surrogate,
) -> usize {
    let bytes = index
        .memtable()
        .with_scope_postings(0, 0, key.scope(), |postings| {
            let mut bytes = 0usize;
            for (term, list) in postings {
                for posting in list.iter().filter(|posting| posting.doc_id == surrogate) {
                    let occurrences = posting.positions.len().max(posting.term_freq as usize);
                    let cost = occurrence_cost(key.name_bytes(), term.len()).unwrap_or(usize::MAX);
                    bytes = bytes.saturating_add(cost.saturating_mul(occurrences));
                }
            }
            bytes
        })
        .unwrap_or_default();
    with_ended_row(bytes)
}

/// [`history_bytes_in`] for every document `index` holds under `key`, from
/// one pass over the scope's postings. A document the map lacks adds nothing.
pub(super) fn history_bytes_by_surrogate(
    key: &FtsIndexKey,
    index: &LiteFtsIndex,
) -> HashMap<u32, usize> {
    let mut by_surrogate = index
        .memtable()
        .with_scope_postings(0, 0, key.scope(), |postings| {
            let mut by_surrogate: HashMap<u32, usize> = HashMap::new();
            for (term, list) in postings {
                let cost = occurrence_cost(key.name_bytes(), term.len()).unwrap_or(usize::MAX);
                for posting in list.iter() {
                    let occurrences = posting.positions.len().max(posting.term_freq as usize);
                    let bytes = by_surrogate.entry(posting.doc_id.0).or_default();
                    *bytes = bytes.saturating_add(cost.saturating_mul(occurrences));
                }
            }
            by_surrogate
        })
        .unwrap_or_default();
    for bytes in by_surrogate.values_mut() {
        *bytes = with_ended_row(*bytes);
    }
    by_surrogate
}

/// [`history_bytes_in`] for text a statement staged as `tokens`.
pub(super) fn history_bytes_of(key: &FtsIndexKey, tokens: &[String]) -> usize {
    let bytes = tokens.iter().fold(0usize, |bytes, token| {
        bytes.saturating_add(occurrence_cost(key.name_bytes(), token.len()).unwrap_or(usize::MAX))
    });
    with_ended_row(bytes)
}

fn reserve_history_bytes(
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

fn reserve_base_bytes(
    governor: Arc<MemoryGovernor>,
    key: &FtsIndexKey,
) -> Result<ReservationToken, LiteError> {
    let bytes = key
        .name_bytes()
        .checked_mul(4)
        .and_then(|bytes| bytes.checked_add(1024))
        .ok_or_else(|| overflow(key))?;
    memory(governor).reserve(bytes).map_err(|error| LiteError::Backpressure { detail: format!("retained full-text index '{key}': {error}. Increase the FTS budget or reduce indexed fields") })
}

/// The growth one write of `tokens` as `surrogate` adds to an index lease.
struct WriteGrowth {
    bytes: usize,
    slots: usize,
    row: usize,
}

/// Price a write against `dense_slots` and the row's prior estimate `previous`.
///
/// A row seen for the first time adds 128 bytes of row metadata. New dense slots add 16 bytes each.
fn write_growth(
    key: &FtsIndexKey,
    surrogate: Surrogate,
    tokens: &[String],
    dense_slots: usize,
    previous: Option<usize>,
) -> Result<WriteGrowth, LiteError> {
    let slots = (surrogate.0 as usize)
        .checked_add(1)
        .ok_or_else(|| overflow(key))?;
    let dense = slots
        .saturating_sub(dense_slots)
        .checked_mul(16)
        .ok_or_else(|| overflow(key))?;
    let row = estimate_row(key, tokens)?;
    let row_metadata = if previous.is_some() { 0 } else { 128 };
    let bytes = row
        .saturating_sub(previous.unwrap_or(0))
        .checked_add(dense)
        .and_then(|bytes| bytes.checked_add(row_metadata))
        .ok_or_else(|| overflow(key))?;
    Ok(WriteGrowth {
        bytes,
        slots,
        row: previous.unwrap_or(0).max(row),
    })
}

fn reserve_write_bytes(
    governor: Arc<MemoryGovernor>,
    key: &FtsIndexKey,
    bytes: usize,
) -> Result<ReservationToken, LiteError> {
    memory(governor).reserve(bytes).map_err(|error| LiteError::Backpressure { detail: format!("retained full-text index '{key}' needs {bytes} bytes: {error}. Increase the FTS budget or reduce indexed text") })
}

/// The memory one prepared statement adds to a live index lease.
///
/// It reads the live lease for prior row estimates and copies none of them.
/// Publication folds it into the live lease, so live rows price as reopen does.
#[derive(Default)]
pub(super) struct LeaseGrowth {
    chunks: Vec<ReservationToken>,
    /// Dense slots after the staged writes, at least the live lease's.
    dense_slots: usize,
    /// Row estimates the staged writes set.
    rows: HashMap<u32, usize>,
    /// Transient ended versions the staged writes add, with their ending ordinal.
    transient: Vec<(i64, TransientEnd)>,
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
        self.chunks.push(reserve_base_bytes(governor, key)?);
        Ok(())
    }

    /// Reserve `bytes` of history a staged retraction of `surrogate` at
    /// `stamp` ends. An unversioned stamp, or zero bytes, ends nothing and
    /// reserves nothing.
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
        let memory = reserve_history_bytes(governor, key, bytes)?;
        if stamp.keep_history {
            self.chunks.extend(memory);
        } else {
            self.transient.push((
                stamp.ordinal,
                TransientEnd {
                    surrogate: surrogate.0,
                    _memory: memory,
                },
            ));
        }
        Ok(())
    }

    /// Reserve what a staged write of `tokens` as `surrogate` adds over `live`.
    pub(super) fn reserve_write(
        &mut self,
        live: Option<&RetainedIndex>,
        governor: Arc<MemoryGovernor>,
        key: &FtsIndexKey,
        surrogate: Surrogate,
        tokens: &[String],
    ) -> Result<(), LiteError> {
        if tokens.is_empty() {
            return Ok(());
        }
        let previous =
            self.rows.get(&surrogate.0).copied().or_else(|| {
                live.and_then(|live| live.row_estimated_bytes.get(&surrogate.0).copied())
            });
        let growth = write_growth(key, surrogate, tokens, self.dense_slots, previous)?;
        if growth.bytes == 0 {
            return Ok(());
        }
        self.chunks
            .push(reserve_write_bytes(governor, key, growth.bytes)?);
        self.dense_slots = self.dense_slots.max(growth.slots);
        self.rows.insert(surrogate.0, growth.row);
        Ok(())
    }
}

impl RetainedIndex {
    /// A live lease made of `growth` alone, for an index the statement created.
    pub(super) fn from_growth(growth: LeaseGrowth) -> Self {
        let mut lease = Self::default();
        lease.absorb(growth);
        lease
    }

    /// Fold a published statement's growth into this live lease.
    pub(super) fn absorb(&mut self, growth: LeaseGrowth) {
        self.chunks.extend(growth.chunks);
        self.dense_slots = self.dense_slots.max(growth.dense_slots);
        self.row_estimated_bytes.extend(growth.rows);
        for (ordinal, end) in growth.transient {
            self.transient.entry(ordinal).or_default().push(end);
        }
    }

    pub(super) fn reserve_history(
        &mut self,
        governor: Arc<MemoryGovernor>,
        key: &FtsIndexKey,
        index: &LiteFtsIndex,
        surrogate: Surrogate,
    ) -> Result<(), LiteError> {
        let bytes = history_bytes_in(key, index, surrogate);
        self.chunks
            .extend(reserve_history_bytes(governor, key, bytes)?);
        Ok(())
    }

    /// Reserve the history the text `surrogate` holds in `index` adds when a
    /// write at `stamp` ends it. An unversioned stamp, or a document the
    /// index does not hold, reserves nothing.
    pub(super) fn reserve_ended(
        &mut self,
        governor: Arc<MemoryGovernor>,
        key: &FtsIndexKey,
        index: &LiteFtsIndex,
        surrogate: Surrogate,
        stamp: TextStamp,
    ) -> Result<(), LiteError> {
        if !stamp.is_versioned() {
            return Ok(());
        }
        let bytes = history_bytes_in(key, index, surrogate);
        self.reserve_ended_bytes(governor, key, surrogate, bytes, stamp)
    }

    /// [`Self::reserve_ended`] for history `bytes` the caller already priced,
    /// as [`history_bytes_in`] or [`history_bytes_by_surrogate`] returns them.
    pub(super) fn reserve_ended_bytes(
        &mut self,
        governor: Arc<MemoryGovernor>,
        key: &FtsIndexKey,
        surrogate: Surrogate,
        bytes: usize,
        stamp: TextStamp,
    ) -> Result<(), LiteError> {
        if !stamp.is_versioned() {
            return Ok(());
        }
        if stamp.keep_history {
            self.chunks
                .extend(reserve_history_bytes(governor, key, bytes)?);
            return Ok(());
        }
        if bytes == 0 {
            return Ok(());
        }
        let memory = reserve_history_bytes(governor, key, bytes)?;
        self.transient
            .entry(stamp.ordinal)
            .or_default()
            .push(TransientEnd {
                surrogate: surrogate.0,
                _memory: memory,
            });
        Ok(())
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

    pub(super) fn reserve_base(
        &mut self,
        governor: Arc<MemoryGovernor>,
        key: &FtsIndexKey,
    ) -> Result<(), LiteError> {
        self.chunks.push(reserve_base_bytes(governor, key)?);
        Ok(())
    }

    pub(super) fn reserve_write(
        &mut self,
        governor: Arc<MemoryGovernor>,
        key: &FtsIndexKey,
        surrogate: Surrogate,
        tokens: &[String],
    ) -> Result<(), LiteError> {
        if tokens.is_empty() {
            return Ok(());
        }
        let previous = self.row_estimated_bytes.get(&surrogate.0).copied();
        let growth = write_growth(key, surrogate, tokens, self.dense_slots, previous)?;
        if growth.bytes == 0 {
            return Ok(());
        }
        self.chunks
            .push(reserve_write_bytes(governor, key, growth.bytes)?);
        self.dense_slots = self.dense_slots.max(growth.slots);
        self.row_estimated_bytes.insert(surrogate.0, growth.row);
        Ok(())
    }

    pub(super) fn restored(
        governor: Arc<MemoryGovernor>,
        key: &FtsIndexKey,
        index: &LiteFtsIndex,
    ) -> Self {
        let mut bytes = 1024usize.saturating_add(key.name_bytes().saturating_mul(4));
        let mut row_estimated_bytes: HashMap<u32, usize> = HashMap::new();
        let scope = key.scope();
        for term in index.memtable().terms(0, 0, scope) {
            let cost = occurrence_cost(key.name_bytes(), term.len()).unwrap_or(usize::MAX);
            for posting in index.memtable().get_postings(0, 0, scope, &term) {
                let occurrences = if posting.positions.is_empty() {
                    posting.term_freq as usize
                } else {
                    posting.positions.len()
                };
                let row = row_estimated_bytes.entry(posting.doc_id.0).or_default();
                *row = row.saturating_add(cost.saturating_mul(occurrences));
            }
        }
        for row in row_estimated_bytes.values() {
            bytes = bytes.saturating_add(*row).saturating_add(128);
        }
        // Dense slots run to this index's highest surrogate, as `reserve_write`
        // grows them, not to the store-wide surrogate counter.
        let dense_slots = row_estimated_bytes
            .keys()
            .max()
            .map_or(0, |surrogate| *surrogate as usize + 1);
        bytes = bytes.saturating_add(dense_slots.saturating_mul(16));
        Self {
            chunks: vec![memory(governor).charge(bytes)],
            dense_slots,
            row_estimated_bytes,
            transient: BTreeMap::new(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::fts::manager::index_key;
    use nodedb_mem::{EngineLimits, GovernorConfig};

    #[test]
    fn dense_surrogate_growth_is_reserved_before_writes() {
        let governor = Arc::new(
            MemoryGovernor::new(GovernorConfig {
                global_ceiling: 1024 * 1024,
                engine_limits: EngineLimits::uniform(4096),
            })
            .unwrap(),
        );
        let mut lease = RetainedIndex::default();
        lease
            .reserve_base(Arc::clone(&governor), &index_key("docs", ""))
            .unwrap();
        lease
            .reserve_write(
                Arc::clone(&governor),
                &index_key("docs", ""),
                Surrogate(1),
                &["x".into()],
            )
            .unwrap();
        assert!(matches!(
            lease.reserve_write(
                Arc::clone(&governor),
                &index_key("docs", ""),
                Surrogate(1000),
                &["x".into()]
            ),
            Err(LiteError::Backpressure { .. })
        ));
        let used = governor
            .snapshot()
            .into_iter()
            .find(|entry| entry.engine == EngineId::Fts)
            .unwrap()
            .allocated;
        lease
            .reserve_write(
                Arc::clone(&governor),
                &index_key("docs", ""),
                Surrogate(1),
                &["x".into()],
            )
            .unwrap();
        assert_eq!(
            governor
                .snapshot()
                .into_iter()
                .find(|entry| entry.engine == EngineId::Fts)
                .unwrap()
                .allocated,
            used
        );
        drop(lease);
        assert_eq!(
            governor
                .snapshot()
                .into_iter()
                .find(|entry| entry.engine == EngineId::Fts)
                .unwrap()
                .allocated,
            0
        );
    }
    #[test]
    fn anchored_term_migration_reuses_leases_and_admits_a_replacement() {
        use crate::engine::fts::manager::FtsCollectionManager;
        use nodedb_types::{Value, text_search::TextSearchParams};
        let governor = Arc::new(
            MemoryGovernor::new(GovernorConfig {
                global_ceiling: 64 * 1024 * 1024,
                engine_limits: EngineLimits::uniform(768 * 1024),
            })
            .unwrap(),
        );
        let mut manager = FtsCollectionManager::new(Arc::clone(&governor));
        for term in 0..12 {
            manager
                .index_document("docs", &format!("anchor{term}"), &format!("word{term:02}"))
                .unwrap();
        }
        let mut warm = None;
        for term in 0..12 {
            let text = format!("word{term:02}");
            for mover in 0..64 {
                manager
                    .index_document("docs", &format!("mover{mover}"), &text)
                    .unwrap();
            }
            let used = governor
                .snapshot()
                .into_iter()
                .find(|entry| entry.engine == EngineId::Fts)
                .unwrap()
                .allocated;
            if let Some(warm) = warm {
                assert_eq!(used, warm);
            } else {
                warm = Some(used);
            }
        }
        for term in 0..12 {
            let hits = manager
                .search(
                    "docs",
                    "",
                    &format!("word{term:02}"),
                    100,
                    &TextSearchParams::default(),
                )
                .unwrap();
            assert!(hits.iter().any(|hit| hit.doc_id == format!("anchor{term}")));
        }
        let mut candidate = manager
            .begin_replacement("docs", manager.current_declaration_record("docs"))
            .unwrap();
        for term in 0..12 {
            let id = format!("anchor{term}");
            let surrogate = manager.reserve_surrogate("docs", &id).unwrap();
            candidate
                .index_document_fields(
                    &id,
                    surrogate,
                    &HashMap::from([("body".into(), Value::String(format!("word{term:02}")))]),
                )
                .unwrap();
        }
        for mover in 0..64 {
            let id = format!("mover{mover}");
            let surrogate = manager.reserve_surrogate("docs", &id).unwrap();
            candidate
                .index_document_fields(
                    &id,
                    surrogate,
                    &HashMap::from([("body".into(), Value::String("word11".into()))]),
                )
                .unwrap();
        }
        manager.publish_replacement(candidate).unwrap();
        assert_eq!(
            manager
                .search("docs", "body", "word11", 100, &TextSearchParams::default())
                .unwrap()
                .len(),
            65
        );
    }
    #[test]
    fn restored_identical_rows_keep_credit_while_token_diversification_reserves_growth() {
        use crate::engine::fts::manager::resident_index;
        let governor = crate::engine::fts::manager::test_governor();
        let index = resident_index(Arc::clone(&governor));
        let tokens = index
            .analyze_for_collection(0, 0, "docs", "abcdef")
            .unwrap();
        index
            .index_analyzed_document(0, 0, "docs", Surrogate(1), &tokens)
            .unwrap();
        let mut lease =
            RetainedIndex::restored(Arc::clone(&governor), &index_key("docs", ""), &index);
        let before = governor
            .snapshot()
            .into_iter()
            .find(|entry| entry.engine == EngineId::Fts)
            .unwrap()
            .allocated;
        lease
            .reserve_write(
                Arc::clone(&governor),
                &index_key("docs", ""),
                Surrogate(1),
                &tokens,
            )
            .unwrap();
        assert_eq!(
            governor
                .snapshot()
                .into_iter()
                .find(|entry| entry.engine == EngineId::Fts)
                .unwrap()
                .allocated,
            before
        );
        let diverse = index
            .analyze_for_collection(0, 0, "docs", "ab cde")
            .unwrap();
        assert!(diverse.len() > tokens.len());
        lease
            .reserve_write(
                Arc::clone(&governor),
                &index_key("docs", ""),
                Surrogate(1),
                &diverse,
            )
            .unwrap();
        assert!(
            governor
                .snapshot()
                .into_iter()
                .find(|entry| entry.engine == EngineId::Fts)
                .unwrap()
                .allocated
                > before
        );
    }

    #[test]
    fn whitespace_and_stopwords_charge_no_postings_from_raw_text_size() {
        use crate::engine::fts::manager::FtsCollectionManager;
        let governor = Arc::new(
            MemoryGovernor::new(GovernorConfig {
                global_ceiling: 1024 * 1024,
                engine_limits: EngineLimits::uniform(4096),
            })
            .unwrap(),
        );
        let mut manager = FtsCollectionManager::new(Arc::clone(&governor));
        manager
            .index_document("docs", "id", &" ".repeat(16384))
            .unwrap();
        let base = governor
            .snapshot()
            .into_iter()
            .find(|entry| entry.engine == EngineId::Fts)
            .unwrap()
            .allocated;
        manager
            .index_document("docs", "id", &"the and ".repeat(2048))
            .unwrap();
        assert_eq!(
            governor
                .snapshot()
                .into_iter()
                .find(|entry| entry.engine == EngineId::Fts)
                .unwrap()
                .allocated,
            base
        );
        assert!(
            manager.indices[&index_key("docs", "")]
                .memtable()
                .is_empty()
        );
    }

    #[test]
    fn candidate_budget_refusal_preserves_prior_search_and_releases_private_credit() {
        use crate::engine::fts::manager::FtsCollectionManager;
        use nodedb_types::{Value, text_search::TextSearchParams};
        let governor = Arc::new(
            MemoryGovernor::new(GovernorConfig {
                global_ceiling: 1024 * 1024,
                engine_limits: EngineLimits::uniform(4096),
            })
            .unwrap(),
        );
        let mut manager = FtsCollectionManager::new(Arc::clone(&governor));
        manager.index_document("docs", "id", "alpha").unwrap();
        let prior = governor
            .snapshot()
            .into_iter()
            .find(|entry| entry.engine == EngineId::Fts)
            .unwrap()
            .allocated;
        let mut candidate = manager
            .begin_replacement("docs", manager.current_declaration_record("docs"))
            .unwrap();
        let surrogate = manager.reserve_surrogate("docs", "id").unwrap();
        assert!(matches!(
            candidate.index_document_fields(
                "id",
                surrogate,
                &HashMap::from([(
                    "body".into(),
                    Value::String("beta gamma delta epsilon zeta eta theta iota".into())
                )])
            ),
            Err(LiteError::Backpressure { .. })
        ));
        assert_eq!(
            manager
                .search("docs", "", "alpha", 10, &TextSearchParams::default())
                .unwrap()
                .len(),
            1
        );
        drop(candidate);
        assert_eq!(
            governor
                .snapshot()
                .into_iter()
                .find(|entry| entry.engine == EngineId::Fts)
                .unwrap()
                .allocated,
            prior
        );
    }
}
