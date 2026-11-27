// SPDX-License-Identifier: Apache-2.0

//! The system-time history of one Lite text index.
//!
//! A write at an ordinal ends the document's indexed version at that ordinal
//! and starts the new one there. The ended version keeps its analyzed
//! tokens, so a read at an earlier cut still matches it. A write at
//! [`UNVERSIONED`] keeps no history. The logic lives in
//! `nodedb_fts::history`. This module runs it over a resident index.
//!
//! A transient ended version lives until the purge horizon passes the
//! ordinal that ended it, in a collection of any kind.

use crate::engine::fts::FtsIndexKey;
use std::collections::{HashMap, HashSet};

use nodedb_fts::StagedView;
use nodedb_fts::backend::{FtsBackend, FtsHistoryRead, FtsHistoryWrite};
use nodedb_fts::history::{self, HistoryDoc, TextCut, UNVERSIONED};
use nodedb_types::Surrogate;

use super::registry::{FtsCollectionManager, fts_err, read_err};
use crate::engine::fts::LiteFtsIndex;
use crate::error::LiteError;

/// The history address uses the exact collection and field, with both scope IDs zero.
fn history_doc(key: &FtsIndexKey, surrogate: Surrogate) -> HistoryDoc<'_> {
    HistoryDoc {
        database_id: 0,
        tid: 0,
        index: key.scope(),
        surrogate,
    }
}

/// Terms of one document in position order. A posting without positions adds
/// its term once per occurrence, after the placed tokens.
#[derive(Default)]
struct DocTerms<'a> {
    placed: Vec<(u32, &'a str)>,
    unplaced: Vec<&'a str>,
}

impl<'a> DocTerms<'a> {
    /// Add one posting of `term`: its positions, or `term_freq` unplaced
    /// copies when it records no positions.
    fn add(&mut self, term: &'a str, positions: &[u32], term_freq: u32) {
        if positions.is_empty() {
            self.unplaced
                .extend(std::iter::repeat_n(term, term_freq as usize));
        } else {
            self.placed.extend(positions.iter().map(|&p| (p, term)));
        }
    }

    fn into_tokens(mut self) -> Vec<String> {
        self.placed.sort_unstable();
        self.placed
            .into_iter()
            .map(|(_, term)| term)
            .chain(self.unplaced)
            .map(str::to_owned)
            .collect()
    }
}

/// The analyzed tokens `surrogate` holds in index `key`, in position order.
pub(super) fn indexed_tokens(
    idx: &LiteFtsIndex,
    key: &FtsIndexKey,
    surrogate: Surrogate,
) -> Vec<String> {
    idx.memtable()
        .with_scope_postings(0, 0, key.scope(), |postings| {
            let mut terms = DocTerms::default();
            for (term, list) in postings {
                for posting in list.iter().filter(|p| p.doc_id == surrogate) {
                    terms.add(term.as_str(), &posting.positions, posting.term_freq);
                }
            }
            terms.into_tokens()
        })
        .unwrap_or_default()
}

/// [`indexed_tokens`] for every document index `key` holds, from one pass
/// over the scope's postings.
pub(super) fn indexed_tokens_by_surrogate(
    idx: &LiteFtsIndex,
    key: &FtsIndexKey,
) -> HashMap<u32, Vec<String>> {
    idx.memtable()
        .with_scope_postings(0, 0, key.scope(), |postings| {
            let mut by_surrogate: HashMap<u32, DocTerms> = HashMap::new();
            for (term, list) in postings {
                for posting in list.iter() {
                    by_surrogate.entry(posting.doc_id.0).or_default().add(
                        term.as_str(),
                        &posting.positions,
                        posting.term_freq,
                    );
                }
            }
            by_surrogate
                .into_iter()
                .map(|(surrogate, terms)| (surrogate, terms.into_tokens()))
                .collect()
        })
        .unwrap_or_default()
}

/// Remove `surrogate` from index `key`, ending its indexed version at
/// `ordinal`. An index that does not hold the document changes nothing.
pub(super) fn retract_at(
    collection: &str,
    idx: &mut LiteFtsIndex,
    key: &FtsIndexKey,
    surrogate: Surrogate,
    ordinal: i64,
) -> Result<(), LiteError> {
    if !holds(collection, idx, key, surrogate)? {
        return Ok(());
    }
    let tokens = if ordinal != UNVERSIONED {
        indexed_tokens(idx, key, surrogate)
    } else {
        Vec::new()
    };
    end_and_remove(collection, idx, key, surrogate, ordinal, tokens)
}

/// The history step of [`retract_at`] for a caller that already read the
/// document's `tokens` from [`indexed_tokens_by_surrogate`]. It ends the
/// indexed version of `surrogate` at `ordinal` and returns whether index
/// `key` holds the document. The postings stay. The caller removes every
/// held document in one batch. An unversioned `ordinal` ignores `tokens`.
pub(super) fn end_held_version(
    collection: &str,
    idx: &mut LiteFtsIndex,
    key: &FtsIndexKey,
    surrogate: Surrogate,
    ordinal: i64,
    tokens: Vec<String>,
) -> Result<bool, LiteError> {
    if !holds(collection, idx, key, surrogate)? {
        return Ok(false);
    }
    end_version(collection, idx, key, surrogate, ordinal, tokens)?;
    Ok(true)
}

/// Whether index `key` records a length for `surrogate`.
fn holds(
    collection: &str,
    idx: &LiteFtsIndex,
    key: &FtsIndexKey,
    surrogate: Surrogate,
) -> Result<bool, LiteError> {
    Ok(idx
        .backend()
        .read_doc_length(0, 0, key.scope(), surrogate)
        .map_err(|e| fts_err(collection, e))?
        .is_some())
}

fn end_and_remove(
    collection: &str,
    idx: &mut LiteFtsIndex,
    key: &FtsIndexKey,
    surrogate: Surrogate,
    ordinal: i64,
    tokens: Vec<String>,
) -> Result<(), LiteError> {
    end_version(collection, idx, key, surrogate, ordinal, tokens)?;
    idx.remove_document(0, 0, key.scope(), surrogate)
        .map_err(|e| fts_err(collection, e))
}

/// End the indexed version of `surrogate` at `ordinal`, keeping `tokens` in
/// the history. An unversioned `ordinal` keeps no history.
fn end_version(
    collection: &str,
    idx: &mut LiteFtsIndex,
    key: &FtsIndexKey,
    surrogate: Surrogate,
    ordinal: i64,
    tokens: Vec<String>,
) -> Result<(), LiteError> {
    if ordinal == UNVERSIONED {
        return Ok(());
    }
    history::end_version(
        idx.backend_mut(),
        history_doc(key, surrogate),
        ordinal,
        || Ok(tokens),
    )
    .map_err(|e| fts_err(collection, e))
}

/// Erase `surrogate` from index `key`: its live text leaves with no history,
/// then every ended version and live start of it leaves the history.
pub(super) fn purge_at(
    collection: &str,
    idx: &mut LiteFtsIndex,
    key: &FtsIndexKey,
    surrogate: Surrogate,
) -> Result<(), LiteError> {
    retract_at(collection, idx, key, surrogate, UNVERSIONED)?;
    let scope = key.scope();
    let mut ended = Vec::new();
    idx.backend()
        .scan_ended(&mut |row| {
            if row.surrogate == surrogate && row.index == scope {
                ended.push(row.to_key());
            }
        })
        .map_err(|e| fts_err(collection, e))?;
    let mut live = Vec::new();
    idx.backend()
        .scan_live(&mut |row| {
            if row.surrogate == surrogate && row.index == scope {
                live.push(row.to_key());
            }
        })
        .map_err(|e| fts_err(collection, e))?;
    let backend = idx.backend_mut();
    backend
        .remove_ended(&ended)
        .map_err(|e| fts_err(collection, e))?;
    backend
        .remove_live(&live)
        .map_err(|e| fts_err(collection, e))
}

/// Index `tokens` as the text of `surrogate` in index `key`, live from
/// `ordinal`. The caller retracts the prior text first. Empty tokens index
/// nothing and record no start.
pub(super) fn index_at(
    collection: &str,
    idx: &mut LiteFtsIndex,
    key: &FtsIndexKey,
    surrogate: Surrogate,
    tokens: &[String],
    ordinal: i64,
) -> Result<(), LiteError> {
    idx.index_analyzed_document(0, 0, key.scope(), surrogate, tokens)
        .map_err(|e| fts_err(collection, e))?;
    if tokens.is_empty() {
        return Ok(());
    }
    history::start_version(idx.backend_mut(), history_doc(key, surrogate), ordinal)
        .map_err(|e| fts_err(collection, e))
}

/// The view of index `key` at ordinal `at`: the documents it hides and the
/// ended versions it reads in their place. `None` when the cut reads the
/// index unchanged.
pub(super) fn cut_view_at(
    collection: &str,
    idx: &LiteFtsIndex,
    key: &FtsIndexKey,
    at: i64,
) -> Result<Option<StagedView>, LiteError> {
    let view = history::cut_view(idx.backend(), 0, 0, key.scope(), TextCut::at(at))
        .map_err(|e| read_err(collection, e))?;
    Ok((!view.is_empty()).then(|| view.into_staged()))
}

/// Add to `surrogates` every document with a history row in `idx` that a purge at
/// `horizon` drops: an ended version ended at or below it, or a live start at or below it.
fn purged_surrogates(
    collection: &str,
    idx: &LiteFtsIndex,
    horizon: i64,
    surrogates: &mut HashSet<u32>,
) -> Result<(), LiteError> {
    let backend = idx.backend();
    backend
        .scan_ended(&mut |row| {
            if row.sys_to <= horizon {
                surrogates.insert(row.surrogate.0);
            }
        })
        .map_err(|e| fts_err(collection, e))?;
    backend
        .scan_live(&mut |row| {
            if row.sys_from <= horizon {
                surrogates.insert(row.surrogate.0);
            }
        })
        .map_err(|e| fts_err(collection, e))
}

/// Drop the history rows of `idx` no cut at or above `horizon` reads.
/// Returns the number of ended versions dropped.
fn purge_below(collection: &str, idx: &mut LiteFtsIndex, horizon: i64) -> Result<usize, LiteError> {
    history::purge_below(idx.backend_mut(), &|_, _, _| Some(horizon))
        .map_err(|e| fts_err(collection, e))
}

/// Drop the ended versions of index `key` that `ends` names as
/// `(surrogate, ending ordinal)`, and add each dropped document to
/// `surrogates`. Returns the number of ended versions dropped.
fn drop_ended(
    collection: &str,
    idx: &mut LiteFtsIndex,
    key: &FtsIndexKey,
    ends: &[(u32, i64)],
    surrogates: &mut HashSet<u32>,
) -> Result<usize, LiteError> {
    if ends.is_empty() {
        return Ok(0);
    }
    let named: HashSet<(u32, i64)> = ends.iter().copied().collect();
    let scope = key.scope();
    let mut dropped = Vec::new();
    idx.backend()
        .scan_ended(&mut |row| {
            if row.index == scope && named.contains(&(row.surrogate.0, row.sys_to)) {
                surrogates.insert(row.surrogate.0);
                dropped.push(row.to_key());
            }
        })
        .map_err(|e| fts_err(collection, e))?;
    idx.backend_mut()
        .remove_ended(&dropped)
        .map_err(|e| fts_err(collection, e))?;
    Ok(dropped.len())
}

impl FtsCollectionManager {
    /// Every collection with a text index.
    pub(crate) fn text_collections(&self) -> HashSet<String> {
        self.indices
            .keys()
            .map(|key| key.collection().to_owned())
            .collect()
    }

    /// Drop the text history no retained cut reads. `horizon_of(collection)`
    /// names each collection's horizon, `None` to keep its whole history.
    /// Each transient ended version at or below `transient_horizon` drops in
    /// every collection, and its memory reservation is released. Returns the
    /// number of ended versions dropped.
    ///
    /// The id of each document whose last history row the purge drops is then
    /// released, unless an index of any collection still holds the document.
    pub(crate) fn purge_versions_below(
        &mut self,
        horizon_of: &dyn Fn(&str) -> Option<i64>,
        transient_horizon: i64,
    ) -> Result<usize, LiteError> {
        let mut dropped = 0;
        let mut purged = HashSet::new();
        for (key, index) in self.indices.iter_mut() {
            let collection = key.collection();
            let horizon = horizon_of(collection);
            let through = horizon.map_or(transient_horizon, |h| h.max(transient_horizon));
            let ends = self
                .retained
                .get_mut(key)
                .map(|lease| lease.take_transient_through(through))
                .unwrap_or_default();
            dropped += drop_ended(collection, index, key, &ends, &mut purged)?;
            if let Some(horizon) = horizon {
                purged_surrogates(collection, index, horizon, &mut purged)?;
                dropped += purge_below(collection, index, horizon)?;
            }
        }
        self.release_unheld(purged)?;
        Ok(dropped)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::fts::manager::index_key;
    use crate::engine::fts::manager::registry::{resident_index, test_governor};

    fn tokens(words: &[&str]) -> Vec<String> {
        words.iter().map(|w| (*w).to_owned()).collect()
    }

    /// Doc 1 indexed at 10 and updated at 20. A cut at 15 hides the live
    /// text and reads the ended tokens in their original order.
    #[test]
    fn an_update_ends_the_version_with_its_tokens() {
        let mut idx = resident_index(test_governor());
        let doc = Surrogate(1);
        index_at(
            "c",
            &mut idx,
            &index_key("c", ""),
            doc,
            &tokens(&["alpha", "beta", "alpha"]),
            10,
        )
        .expect("index");
        retract_at("c", &mut idx, &index_key("c", ""), doc, 20).expect("retract");
        index_at(
            "c",
            &mut idx,
            &index_key("c", ""),
            doc,
            &tokens(&["gamma"]),
            20,
        )
        .expect("index");

        let view = cut_view_at("c", &idx, &index_key("c", ""), 15)
            .expect("view")
            .expect("the cut differs from the live index");
        assert!(view.hides(doc));
        let ended = view.doc(doc).expect("the ended version");
        assert_eq!(ended.tokens, tokens(&["alpha", "beta", "alpha"]));
        assert!(
            cut_view_at("c", &idx, &index_key("c", ""), 20)
                .expect("view")
                .is_none()
        );
    }

    /// An unversioned write keeps no history.
    #[test]
    fn an_unversioned_write_keeps_no_history() {
        let mut idx = resident_index(test_governor());
        let doc = Surrogate(1);
        index_at(
            "c",
            &mut idx,
            &index_key("c", ""),
            doc,
            &tokens(&["alpha"]),
            UNVERSIONED,
        )
        .expect("index");
        retract_at("c", &mut idx, &index_key("c", ""), doc, UNVERSIONED).expect("retract");
        assert!(
            cut_view_at("c", &idx, &index_key("c", ""), 5)
                .expect("view")
                .is_none()
        );
    }

    /// The manager purge bounds the history of each collection with a
    /// horizon, and keeps the whole history of one without.
    #[test]
    fn a_manager_purge_bounds_history_per_collection() {
        use std::collections::HashMap;

        use nodedb_types::Value;

        let mut mgr = FtsCollectionManager::new(test_governor());
        let body = |text: &str| HashMap::from([("body".to_owned(), Value::String(text.into()))]);
        for collection in ["plain", "kept"] {
            for (round, text) in ["alpha", "beta", "gamma"].into_iter().enumerate() {
                let ordinal = 10 * (round as i64 + 1);
                mgr.index_document_fields_at(
                    collection,
                    "d1",
                    &body(text),
                    crate::engine::fts::manager::TextStamp::kept(ordinal),
                )
                .expect("index");
            }
        }
        let ended_at = |mgr: &FtsCollectionManager, collection: &str, at: i64| {
            let idx = mgr
                .indices
                .get(&index_key(collection, ""))
                .expect("whole-document index");
            cut_view_at(collection, idx, &index_key(collection, ""), at)
                .expect("view")
                .is_some()
        };
        assert!(ended_at(&mgr, "plain", 15));
        let dropped = mgr
            .purge_versions_below(
                &|collection| (collection == "plain").then_some(30),
                i64::MIN,
            )
            .expect("purge");
        assert_eq!(dropped, 4, "two ended versions in each plain index");
        assert!(!ended_at(&mgr, "plain", 15), "the plain history is purged");
        assert!(!ended_at(&mgr, "plain", 25));
        assert!(
            ended_at(&mgr, "kept", 15),
            "a collection without a horizon keeps it"
        );
        assert!(ended_at(&mgr, "kept", 25));
    }

    /// A purge at the horizon drops the versions ended at or below it.
    #[test]
    fn a_purge_drops_the_versions_below_the_horizon() {
        let mut idx = resident_index(test_governor());
        let doc = Surrogate(1);
        index_at(
            "c",
            &mut idx,
            &index_key("c", ""),
            doc,
            &tokens(&["alpha"]),
            10,
        )
        .expect("index");
        retract_at("c", &mut idx, &index_key("c", ""), doc, 20).expect("retract");
        assert!(
            cut_view_at("c", &idx, &index_key("c", ""), 15)
                .expect("view")
                .is_some()
        );
        assert_eq!(purge_below("c", &mut idx, 25).expect("purge"), 1);
        assert!(
            cut_view_at("c", &idx, &index_key("c", ""), 15)
                .expect("view")
                .is_none()
        );
    }
}
