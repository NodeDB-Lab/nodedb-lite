// SPDX-License-Identifier: Apache-2.0

//! [`FtsCollectionManager`] state: the index map, the surrogate maps,
//! index-key naming, error mapping, and checkpoint accessors.
//!
//! Wraps `nodedb_fts::FtsIndex<MemoryBackend>` with per-collection management:
//! - Incremental insert/remove on document put/delete
//! - Exact collection and field identities, including the whole-document index
//! - BM25 search delegated directly to nodedb-fts (BMW, analyzers, fuzzy)
//! - Persistent: checkpoint serialized to `Namespace::Fts` on `flush()`,
//!   restored on `NodeDbLite::open` without re-tokenizing source documents.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::fmt::Display;
use std::sync::Arc;

use nodedb_fts::FtsIndex;
use nodedb_fts::FtsIndexError;
use nodedb_fts::backend::memory::MemoryBackend;
use nodedb_fts::lsm::memtable::MemtableConfig;
use nodedb_mem::MemoryGovernor;
use nodedb_types::Surrogate;

use crate::engine::fts::{FtsIndexKey, LiteFtsIndex};
use crate::error::LiteError;

/// A resolved FTS result with the original string doc_id restored.
pub struct FtsResult {
    pub doc_id: String,
    pub score: f32,
    pub fuzzy: bool,
}

/// Exact index identity. An empty field names the whole-document index.
pub fn index_key(collection: &str, field: &str) -> FtsIndexKey {
    FtsIndexKey::new(collection, field)
}

pub(crate) fn key_of_collection(key: &FtsIndexKey, collection: &str) -> bool {
    key.collection() == collection
}

/// Create an index that keeps every posting in its memtable.
///
/// Lite serves phrase positions and checkpoints postings from the memtable
/// alone. A memtable that spilled into a backend segment would drop those
/// postings from both, so the spill thresholds are set out of reach.
pub(crate) fn resident_index(governor: Arc<MemoryGovernor>) -> LiteFtsIndex {
    FtsIndex::with_memtable_config(
        MemoryBackend::new(),
        MemtableConfig {
            max_postings: usize::MAX,
            max_terms: usize::MAX,
        },
        governor,
    )
}

/// Wrap an index-layer write failure as the typed error the write path
/// propagates.
pub(in crate::engine::fts) fn fts_err(collection: &str, e: impl Display) -> LiteError {
    LiteError::FtsIndex {
        collection: collection.to_owned(),
        detail: e.to_string(),
    }
}

/// Classify an index-layer read failure: a query the index cannot run is
/// the caller's error, a memory budget refusal is backpressure, anything
/// else is a failed search.
pub(in crate::engine::fts) fn search_err<E: Display>(
    collection: &str,
    e: FtsIndexError<E>,
) -> LiteError {
    match e {
        FtsIndexError::InvalidQuery(q) => LiteError::FtsQueryInvalid {
            collection: collection.to_owned(),
            detail: q.to_string(),
        },
        FtsIndexError::BudgetExhausted(m) => LiteError::Backpressure {
            detail: format!("full-text search on {collection}: {m}"),
        },
        other => read_err(collection, other),
    }
}

/// Wrap a backend read failure as a failed search.
pub(in crate::engine::fts) fn read_err(collection: &str, e: impl Display) -> LiteError {
    LiteError::FtsSearch {
        collection: collection.to_owned(),
        detail: e.to_string(),
    }
}

/// Manages per-collection (and per-field) in-memory full-text search indexes.
///
/// Each `(collection, field)` pair gets its own `FtsIndex<MemoryBackend>`.
/// An empty field names whole-document text, searched when no field is supplied.
pub struct FtsCollectionManager {
    pub(super) retained: HashMap<FtsIndexKey, super::retained::RetainedIndex>,
    pub(super) declarations:
        std::collections::BTreeMap<String, crate::engine::fts::catalog::SearchDeclarationRecord>,
    /// Exact collection and field identity → FTS index.
    pub(in crate::engine::fts) indices: HashMap<FtsIndexKey, FtsIndex<MemoryBackend>>,
    /// Forward map: original string doc_id → u32 surrogate, global across collections.
    ///
    /// Surrogates come from a counter that starts at 1 and only grows.
    /// `nodedb_fts::Memtable` uses them as direct indices into a `Vec<u8>` fieldnorm
    /// array (`record_doc` calls `vec.resize(surrogate + 1, 0)`). Hashed surrogates
    /// near `u32::MAX` would allocate multi-gigabyte vectors per insert.
    /// A document no index holds live or in history has its mapping released.
    /// The released number leaves a gap and is never reused.
    pub(super) id_to_surrogate: HashMap<String, u32>,
    /// Reverse map: surrogate u32 → original string doc_id.
    pub(super) surrogate_to_id: HashMap<u32, String>,
    /// Next surrogate to assign on first sighting of a doc_id. It never decreases.
    pub(super) next_surrogate: u32,
    /// Reverse map: Origin global surrogate → Lite string doc_id.
    ///
    /// Populated when `FtsIndexDoc` frames arrive from Origin via the sync path.
    /// Needed by `FtsDeleteDoc` to translate the Origin surrogate back to the
    /// Lite string doc_id without dropping the whole collection.
    pub(super) origin_surrogate_to_doc_id: HashMap<u32, String>,
    /// Collection name → bound analyzer name, from `TextOp::SetTextConfig`.
    ///
    /// Retained so indexes created after the analyzer was bound inherit it —
    /// DDL normally binds the analyzer before the first document is written,
    /// when none of the collection's indexes exist yet. See
    /// `super::super::analyzer` for the binding logic.
    pub(in crate::engine::fts) collection_analyzers: HashMap<String, String>,
    /// Collection name → default fuzzy matching, from `TextOp::SetTextConfig`.
    ///
    /// Retained for the same reason as `collection_analyzers`: the DDL that
    /// sets it usually runs before any of the collection's indexes exist.
    pub(in crate::engine::fts) collection_fuzzy_defaults: HashMap<String, bool>,
    /// Memory governor bound into every `FtsIndex` this manager creates.
    pub(in crate::engine::fts) governor: Arc<MemoryGovernor>,
    /// Collections whose live text is cleared in the open commit (`TRUNCATE`).
    pub(super) clearing: HashMap<String, usize>,
    /// Collections whose live text lacks a committed write.
    ///
    /// They refuse reads and staged writes until a rebuild replaces their indexes.
    pub(super) stale: HashSet<String>,
    /// Collections whose FTS index was suspended due to FTS memory budget exhaustion.
    ///
    /// Resident postings and leases for the collection are dropped; declarations,
    /// analyzer bindings, and fuzzy defaults remain, and outbound FTS sync still emits.
    pub(super) suspended: BTreeMap<String, String>,
    /// Prepared statements of the open commit, not yet published or dropped.
    pub(super) staged: Vec<std::sync::Weak<super::prepared::StagedSurrogates>>,
    /// Surrogates a collection rebuild reserved, by collection, until its replacement publishes.
    ///
    /// The candidate indexes are not live yet, so release keeps these mapped.
    pub(super) reserved: HashMap<String, HashSet<u32>>,
    /// Surrogates the indexes an open-time rebuild dropped held, by collection.
    ///
    /// The collection's replacement releases each one no index holds.
    pub(super) orphaned: HashMap<String, HashSet<u32>>,
    pub(super) dirty_indexes: HashSet<FtsIndexKey>,
    pub(super) removed_indexes: HashSet<FtsIndexKey>,
    pub(super) surrogates_dirty: bool,
    pub(super) catalog_dirty: bool,
    pub(super) epoch: u64,
    pub(super) needs_complete: bool,
}

impl FtsCollectionManager {
    pub fn new(governor: Arc<MemoryGovernor>) -> Self {
        Self {
            retained: HashMap::new(),
            declarations: std::collections::BTreeMap::new(),
            indices: HashMap::new(),
            id_to_surrogate: HashMap::new(),
            surrogate_to_id: HashMap::new(),
            // Start at 1: Surrogate(0) is the unassigned sentinel and is
            // rejected by FtsIndex::index_document with SurrogateOutOfRange.
            next_surrogate: 1,
            origin_surrogate_to_doc_id: HashMap::new(),
            collection_analyzers: HashMap::new(),
            collection_fuzzy_defaults: HashMap::new(),
            governor,
            clearing: HashMap::new(),
            stale: HashSet::new(),
            suspended: BTreeMap::new(),
            staged: Vec::new(),
            reserved: HashMap::new(),
            orphaned: HashMap::new(),
            dirty_indexes: HashSet::new(),
            removed_indexes: HashSet::new(),
            surrogates_dirty: false,
            catalog_dirty: false,
            epoch: 0,
            needs_complete: false,
        }
    }

    /// Look up or allocate a surrogate for a string `doc_id`.
    ///
    /// Returns the existing surrogate if `doc_id` has been indexed before,
    /// otherwise assigns the next sequential u32 and records the mapping
    /// in both directions. Fails when the u32 surrogate space is used up.
    pub(super) fn surrogate_for(
        &mut self,
        collection: &str,
        doc_id: &str,
    ) -> Result<Surrogate, LiteError> {
        if let Some(&s) = self.id_to_surrogate.get(doc_id) {
            return Ok(Surrogate(s));
        }
        let s = self.next_surrogate;
        self.next_surrogate = s.checked_add(1).ok_or_else(|| {
            fts_err(
                collection,
                format!(
                    "no surrogate left for document '{doc_id}': all u32 surrogates are assigned"
                ),
            )
        })?;
        self.id_to_surrogate.insert(doc_id.to_owned(), s);
        self.surrogate_to_id.insert(s, doc_id.to_owned());
        self.mark_surrogates_dirty();
        Ok(Surrogate(s))
    }

    pub(crate) fn begin_clear(&mut self, collection: &str) {
        let count = self.clearing.entry(collection.to_owned()).or_default();
        *count = count.saturating_add(1);
    }

    pub(crate) fn end_clear(&mut self, collection: &str) {
        if let Some(count) = self.clearing.get_mut(collection) {
            *count = count.saturating_sub(1);
            if *count == 0 {
                self.clearing.remove(collection);
            }
        }
    }

    pub(crate) fn is_clearing(&self, collection: &str) -> bool {
        self.clearing.contains_key(collection)
    }

    /// Look up an existing surrogate without allocating one.
    pub(super) fn lookup_surrogate(&self, doc_id: &str) -> Option<Surrogate> {
        self.id_to_surrogate.get(doc_id).copied().map(Surrogate)
    }

    /// The string doc_id a surrogate from `key`'s postings stands for.
    ///
    /// A surrogate is released only once no index holds it. A posting whose
    /// surrogate has no doc_id means the index and the surrogate maps disagree.
    pub(super) fn doc_id_of(&self, collection: &str, s: Surrogate) -> Result<&str, LiteError> {
        self.surrogate_to_id
            .get(&s.0)
            .map(String::as_str)
            .ok_or_else(|| {
                read_err(
                    collection,
                    format!("posting references surrogate {} with no document id", s.0),
                )
            })
    }

    /// Returns true if no collections are indexed.
    pub fn is_empty(&self) -> bool {
        self.indices.is_empty()
    }

    /// Number of distinct collections with active indexes.
    pub fn collection_count(&self) -> usize {
        self.indices
            .keys()
            .map(FtsIndexKey::collection)
            .collect::<HashSet<_>>()
            .len()
    }

    /// Keys of every index belonging to `collection`, per-field and
    /// whole-document alike.
    pub(in crate::engine::fts) fn collection_keys(&self, collection: &str) -> Vec<FtsIndexKey> {
        self.indices
            .keys()
            .filter(|k| key_of_collection(k, collection))
            .cloned()
            .collect()
    }

    /// Whether any document of `collection` was ever text-indexed.
    pub fn has_text_index(&self, collection: &str) -> bool {
        self.indices
            .keys()
            .any(|k| key_of_collection(k, collection))
    }

    /// Drop all FTS indexes for a collection (called on collection drop/truncate).
    ///
    /// Each id only the collection held is released.
    pub fn drop_collection(&mut self, collection: &str) -> Result<(), LiteError> {
        self.remove_collection_postings(collection)
    }

    /// Whether `collection`'s FTS index is currently suspended due to memory pressure.
    pub fn is_suspended(&self, collection: &str) -> bool {
        self.suspended.contains_key(collection)
    }

    /// Sorted list of collection names whose FTS index is suspended.
    pub fn suspended_collections(&self) -> Vec<String> {
        self.suspended.keys().cloned().collect()
    }

    /// Sorted list of collection names whose FTS index is stale.
    pub fn stale_collections(&self) -> Vec<String> {
        let mut stale: Vec<String> = self.stale.iter().cloned().collect();
        stale.sort();
        stale
    }

    /// Whether any collection has a suspended or stale FTS index.
    pub fn has_degraded_collections(&self) -> bool {
        !self.suspended.is_empty() || !self.stale.is_empty()
    }

    /// Drop `collection`'s resident postings and retained leases, freeing FTS budget immediately.
    ///
    /// Preserves declarations, analyzer bindings, and fuzzy defaults so the collection can
    /// resume after `TRUNCATE`, declaration narrowing, or reopen under a larger budget.
    pub(crate) fn suspend_collection(
        &mut self,
        collection: &str,
        reason: impl Into<String>,
    ) -> Result<(), LiteError> {
        let mut candidates =
            self.surrogates_of_indexes(|key| key_of_collection(key, collection))?;
        if let Some(orphaned) = self.orphaned.remove(collection) {
            candidates.extend(orphaned);
        }
        if let Some(reserved) = self.reserved.remove(collection) {
            candidates.extend(reserved);
        }
        self.stale.remove(collection);
        let removed_keys: Vec<_> = self
            .indices
            .keys()
            .filter(|key| key_of_collection(key, collection))
            .cloned()
            .collect();
        self.indices
            .retain(|key, _| !key_of_collection(key, collection));
        self.retained
            .retain(|key, _| !key_of_collection(key, collection));
        for key in removed_keys {
            self.mark_index_removed(key);
        }
        self.suspended.insert(collection.to_owned(), reason.into());
        self.release_unheld(candidates)
    }

    /// Clear suspension state for `collection` (called on TRUNCATE or full collection rebuild).
    pub(crate) fn clear_suspended(&mut self, collection: &str) {
        self.suspended.remove(collection);
    }

    /// Extract outbound `(doc_id, [(field, text)])` tuples without touching local FTS indexes.
    pub(crate) fn extract_outbound_texts(
        &self,
        collection: &str,
        rows: &[(&str, Option<nodedb_types::Value>)],
    ) -> Result<super::prepared::OutboundDocumentTexts, LiteError> {
        let declaration = self.declaration_for(collection);
        let mut outbound = Vec::with_capacity(rows.len());
        for (id, body) in rows {
            let pairs = super::prepared::outbound_pairs_for_body(
                collection,
                id,
                body.as_ref(),
                declaration,
            )?;
            outbound.push(((*id).to_owned(), pairs));
        }
        Ok(outbound)
    }

    // ── Checkpoint helpers (used by core.rs flush/restore) ────────────────────

    /// Borrow the index map, surrogate map, and next-surrogate counter for
    /// serialization.  Called by `checkpoint::serialize_fts`.
    #[cfg(test)]
    pub(crate) fn checkpoint_data(
        &self,
    ) -> (
        &HashMap<FtsIndexKey, FtsIndex<MemoryBackend>>,
        &HashMap<String, u32>,
        u32,
    ) {
        (&self.indices, &self.id_to_surrogate, self.next_surrogate)
    }

    /// Replace internal state from a restored checkpoint.  Called by
    /// `restore_fts_indices` when a valid checkpoint is found.
    ///
    /// The checkpoint keeps no text history. Each mapped id no restored index
    /// holds live is released, and the counter keeps its value.
    pub(crate) fn load_checkpoint(
        &mut self,
        indices: HashMap<FtsIndexKey, FtsIndex<MemoryBackend>>,
        id_to_surrogate: HashMap<String, u32>,
        surrogate_to_id: HashMap<u32, String>,
        next_surrogate: u32,
    ) -> Result<(), LiteError> {
        let mut next_retained = HashMap::with_capacity(indices.len());
        for (key, index) in &indices {
            let lease =
                super::retained::RetainedIndex::restored(Arc::clone(&self.governor), key, index)?;
            next_retained.insert(key.clone(), lease);
        }
        self.retained = next_retained;
        self.indices = indices;
        self.id_to_surrogate = id_to_surrogate;
        self.surrogate_to_id = surrogate_to_id;
        self.next_surrogate = next_surrogate;
        self.stale.clear();
        self.suspended.clear();
        self.clear_dirty_after_restore();
        // origin_surrogate_to_doc_id is not persisted across restarts because
        // origin surrogates are only relevant for the lifetime of a sync session;
        // FtsIndexDoc frames re-register the mapping on re-sync.
        self.release_all_unheld()
    }
}

/// Build a real, uncapped governor for FTS tests across `engine::fts`.
#[cfg(test)]
pub(crate) fn test_governor() -> Arc<MemoryGovernor> {
    use nodedb_mem::{EngineLimits, GovernorConfig};

    let per_engine = usize::MAX / nodedb_mem::EngineId::ALL.len();
    Arc::new(
        MemoryGovernor::new(GovernorConfig {
            global_ceiling: per_engine * nodedb_mem::EngineId::ALL.len(),
            engine_limits: EngineLimits::uniform(per_engine),
        })
        .expect("test governor"),
    )
}

#[cfg(test)]
mod tests {
    use super::{index_key, key_of_collection};

    #[test]
    fn no_field_name_produces_the_whole_document_key() {
        let whole = index_key("col", "");
        for field in ["_doc", ":", "doc", "col"] {
            assert_ne!(index_key("col", field), whole, "field {field:?}");
        }
    }

    #[test]
    fn keys_are_owned_by_their_collection_only() {
        assert!(key_of_collection(&index_key("col", ""), "col"));
        assert!(key_of_collection(&index_key("col", "title"), "col"));
        assert!(!key_of_collection(&index_key("column", ""), "col"));
        assert!(!key_of_collection(&index_key("col:title", ""), "col"));
    }
}
