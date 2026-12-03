// SPDX-License-Identifier: Apache-2.0

//! Text reads of [`FtsCollectionManager`] at a system-time cut.
//!
//! A read at ordinal `at` reads each index through its cut view. A document
//! indexed after the cut is hidden. A version ended after the cut competes
//! in the ranking from its tokens. BM25 scores use the current corpus
//! statistics, as on Origin.

use std::collections::{HashMap, HashSet};

use nodedb_fts::backend::FtsBackend;
use nodedb_fts::posting::QueryMode as FtsQueryMode;
use nodedb_fts::{FtsSearchParams, StagedView, TextSearchResult};
use nodedb_types::text_search::TextSearchParams;
use nodedb_types::{Surrogate, SurrogateBitmap};

use super::phrase::{TermPositions, phrase_anchor, phrase_score, term_positions};
use super::registry::{FtsCollectionManager, FtsResult, read_err, search_err};
use super::search::{Resolved, fts_mode};
use super::versioned::cut_view_at;
use crate::error::LiteError;

/// The cut one text read takes.
#[derive(Clone, Copy)]
pub(crate) struct CutScope<'a> {
    /// Boolean mode and fuzzy matching of the query.
    pub params: &'a TextSearchParams,
    /// The documents visible at the cut that the read admits. They bound
    /// the live documents and the ended versions alike. `None` admits all.
    pub allowed: Option<&'a HashSet<String>>,
    /// The system-time ordinal of the cut.
    pub at: i64,
}

/// One BM25 query against an index read through `staged`.
pub(super) fn staged_query(
    collection: &str,
    index: &Resolved<'_>,
    params: FtsSearchParams<'_>,
    staged: Option<&StagedView>,
) -> Result<Vec<TextSearchResult>, LiteError> {
    index
        .idx
        .search_staged(0, 0, index.key.scope(), params, staged)
        .map_err(|e| search_err(collection, e))
}

/// The earliest position at which `phrase` sits in `tokens`, if any.
pub(super) fn token_anchor(tokens: &[String], phrase: &[String]) -> Option<u32> {
    if phrase.is_empty() || tokens.len() < phrase.len() {
        return None;
    }
    tokens
        .windows(phrase.len())
        .position(|window| window == phrase)
        .and_then(|p| u32::try_from(p).ok())
}

impl FtsCollectionManager {
    /// The surrogates of the `allowed` documents the manager knows.
    fn surrogates_of(&self, allowed: &HashSet<String>) -> SurrogateBitmap {
        allowed
            .iter()
            .filter_map(|id| self.lookup_surrogate(id))
            .collect()
    }

    fn is_member_at(
        &self,
        collection: &str,
        index: &Resolved<'_>,
        staged: Option<&StagedView>,
        surrogate: Surrogate,
    ) -> Result<bool, LiteError> {
        let ended = staged.is_some_and(|view| view.doc(surrogate).is_some());
        let live = !staged.is_some_and(|view| view.hides(surrogate))
            && index
                .idx
                .backend()
                .read_doc_length(0, 0, index.key.scope(), surrogate)
                .map_err(|e| read_err(collection, e))?
                .is_some();
        Ok(ended || live)
    }

    /// The documents of `index` a read through `staged` sees, among
    /// `allowed`: each live document the cut keeps, and each ended version
    /// it reads.
    fn members_at(
        &self,
        collection: &str,
        index: &Resolved<'_>,
        staged: Option<&StagedView>,
        allowed: Option<&SurrogateBitmap>,
    ) -> Result<Vec<Surrogate>, LiteError> {
        let mut members = Vec::new();
        match allowed {
            Some(bitmap) => {
                for surrogate in bitmap.iter() {
                    if self.is_member_at(collection, index, staged, surrogate)? {
                        members.push(surrogate);
                    }
                }
            }
            None => {
                for &raw in self.surrogate_to_id.keys() {
                    let surrogate = Surrogate(raw);
                    if self.is_member_at(collection, index, staged, surrogate)? {
                        members.push(surrogate);
                    }
                }
            }
        }
        Ok(members)
    }

    /// [`Self::search_with_allowed`] at a cut: the `field` index is read
    /// through its cut view.
    pub(crate) fn search_at(
        &self,
        collection: &str,
        field: &str,
        query: &str,
        top_k: usize,
        mut cut: CutScope<'_>,
    ) -> Result<Vec<FtsResult>, LiteError> {
        let Some(index) = self.resolve(collection, field)? else {
            return Ok(Vec::new());
        };
        if let Some(pin) = crate::storage::snapshot_scope::scoped_pin() {
            pin.check_collection(collection)?;
            cut.at = cut.at.min(pin.cut().ordinal);
        }
        if top_k == 0 {
            return Ok(Vec::new());
        }
        let prefilter: Option<SurrogateBitmap> = match cut.allowed {
            Some(allowed) => {
                if allowed.is_empty() {
                    return Ok(Vec::new());
                }
                let bitmap = self.surrogates_of(allowed);
                if bitmap.is_empty() {
                    return Ok(Vec::new());
                }
                Some(bitmap)
            }
            None => None,
        };
        let staged = cut_view_at(collection, index.idx, &index.key, cut.at)?;
        let raw = staged_query(
            collection,
            &index,
            FtsSearchParams {
                query,
                top_k,
                fuzzy_enabled: cut.params.fuzzy,
                mode: fts_mode(cut.params.mode),
                prefilter: prefilter.as_ref(),
            },
            staged.as_ref(),
        )?;
        self.materialize_results(collection, raw)
    }

    /// [`Self::scan_all_with_scores`] at a cut: every allowed document the
    /// `field` index holds at the cut, with its BM25 score against `query`.
    /// A held document the query does not match scores `0.0`.
    pub(crate) fn scan_all_with_scores_at(
        &self,
        collection: &str,
        field: &str,
        query: &str,
        mut cut: CutScope<'_>,
    ) -> Result<Vec<(String, f32)>, LiteError> {
        let Some(index) = self.resolve(collection, field)? else {
            return Ok(Vec::new());
        };
        if let Some(pin) = crate::storage::snapshot_scope::scoped_pin() {
            pin.check_collection(collection)?;
            cut.at = cut.at.min(pin.cut().ordinal);
        }
        let staged = cut_view_at(collection, index.idx, &index.key, cut.at)?;
        let allowed = cut.allowed.map(|ids| self.surrogates_of(ids));
        let members = self.members_at(collection, &index, staged.as_ref(), allowed.as_ref())?;
        if members.is_empty() {
            return Ok(Vec::new());
        }
        let prefilter: Option<SurrogateBitmap> =
            cut.allowed.map(|_| members.iter().copied().collect());
        let hits: HashMap<Surrogate, f32> = staged_query(
            collection,
            &index,
            FtsSearchParams {
                query,
                top_k: members.len(),
                fuzzy_enabled: cut.params.fuzzy,
                mode: fts_mode(cut.params.mode),
                prefilter: prefilter.as_ref(),
            },
            staged.as_ref(),
        )?
        .into_iter()
        .map(|r| (r.doc_id, r.score))
        .collect();
        members
            .into_iter()
            .map(|s| {
                let id = self.doc_id_of(collection, s)?.to_owned();
                Ok((id, hits.get(&s).copied().unwrap_or(0.0)))
            })
            .collect()
    }

    /// [`Self::phrase_search`] at a cut: a live document the cut keeps
    /// matches through its postings, and an ended version the cut reads
    /// matches through its tokens.
    pub(crate) fn phrase_search_at(
        &self,
        collection: &str,
        field: &str,
        terms: &[String],
        top_k: usize,
        mut cut: CutScope<'_>,
    ) -> Result<Vec<FtsResult>, LiteError> {
        self.refuse_degraded(collection)?;
        if terms.is_empty() {
            return Ok(Vec::new());
        }
        let Some(index) = self.resolve(collection, field)? else {
            return Ok(Vec::new());
        };
        if let Some(pin) = crate::storage::snapshot_scope::scoped_pin() {
            pin.check_collection(collection)?;
            cut.at = cut.at.min(pin.cut().ordinal);
        }
        let phrase = terms.join(" ");
        let tokens = index
            .idx
            .analyze_for_collection(0, 0, index.key.collection(), &phrase)
            .map_err(|e| read_err(collection, e))?;
        if tokens.is_empty() {
            return Ok(Vec::new());
        }
        let staged = cut_view_at(collection, index.idx, &index.key, cut.at)?;
        let allowed: Option<SurrogateBitmap> = cut.allowed.map(|ids| self.surrogates_of(ids));

        let per_term: Vec<TermPositions> =
            tokens.iter().map(|t| term_positions(&index, t)).collect();
        let mut anchored: Vec<(Surrogate, u32)> = per_term
            .first()
            .map(|first| {
                first
                    .keys()
                    .copied()
                    .filter(|&doc| allowed.as_ref().is_none_or(|bm| bm.contains(doc)))
                    .filter(|&doc| !staged.as_ref().is_some_and(|view| view.hides(doc)))
                    .filter_map(|doc| phrase_anchor(doc, &per_term).map(|p| (doc, p)))
                    .collect()
            })
            .unwrap_or_default();
        if let Some(view) = &staged {
            anchored.extend(
                view.docs()
                    .iter()
                    .filter(|doc| allowed.as_ref().is_none_or(|bm| bm.contains(doc.doc_id)))
                    .filter_map(|doc| token_anchor(&doc.tokens, &tokens).map(|p| (doc.doc_id, p))),
            );
        }
        if anchored.is_empty() {
            return Ok(Vec::new());
        }

        // Every match holds all tokens, so an AND query over the matches
        // returns a score for each of them.
        let prefilter: SurrogateBitmap = anchored.iter().map(|&(doc, _)| doc).collect();
        let scores: HashMap<Surrogate, (f32, bool)> = staged_query(
            collection,
            &index,
            FtsSearchParams {
                query: &phrase,
                top_k: anchored.len(),
                fuzzy_enabled: cut.params.fuzzy,
                mode: FtsQueryMode::And,
                prefilter: Some(&prefilter),
            },
            staged.as_ref(),
        )?
        .into_iter()
        .map(|r| (r.doc_id, (r.score, r.fuzzy)))
        .collect();

        let mut hits: Vec<FtsResult> = anchored
            .into_iter()
            .map(|(doc, earliest)| -> Result<FtsResult, LiteError> {
                let (score, fuzzy) = scores.get(&doc).copied().unwrap_or((0.0, false));
                Ok(FtsResult {
                    doc_id: self.doc_id_of(collection, doc)?.to_owned(),
                    score: phrase_score(score, earliest),
                    fuzzy,
                })
            })
            .collect::<Result<_, _>>()?;
        hits.sort_by(|a, b| b.score.total_cmp(&a.score));
        hits.truncate(top_k);
        Ok(hits)
    }
}

#[cfg(test)]
mod tests {
    use std::collections::{HashMap, HashSet};

    use nodedb_types::text_search::{QueryMode, TextSearchParams};
    use nodedb_types::value::Value;

    use super::super::registry::test_governor;
    use super::super::stamp::TextStamp;
    use super::{CutScope, FtsCollectionManager};

    fn body(text: &str) -> HashMap<String, Value> {
        HashMap::from([("body".to_owned(), Value::String(text.to_owned()))])
    }

    fn ids(results: Vec<super::FtsResult>) -> Vec<String> {
        let mut ids: Vec<String> = results.into_iter().map(|r| r.doc_id).collect();
        ids.sort();
        ids
    }

    /// `d1` holds "alpha" from 10 and "beta" from 20. `d2` holds "alpha"
    /// from 30. `d3` holds "alpha" from 5 to 25.
    fn history() -> FtsCollectionManager {
        let mut mgr = FtsCollectionManager::new(test_governor());
        mgr.index_document_fields_at("c", "d3", &body("alpha"), TextStamp::kept(5))
            .expect("index");
        mgr.index_document_fields_at("c", "d1", &body("alpha"), TextStamp::kept(10))
            .expect("index");
        mgr.index_document_fields_at("c", "d1", &body("beta"), TextStamp::kept(20))
            .expect("index");
        mgr.remove_document_fields_at("c", "d3", TextStamp::kept(25))
            .expect("remove");
        mgr.index_document_fields_at("c", "d2", &body("alpha"), TextStamp::kept(30))
            .expect("index");
        mgr
    }

    fn every() -> HashSet<String> {
        ["d1", "d2", "d3"].iter().map(|s| (*s).to_owned()).collect()
    }

    const PARAMS: TextSearchParams = TextSearchParams {
        fuzzy: false,
        mode: QueryMode::Or,
    };

    fn at<'a>(allowed: &'a HashSet<String>, at: i64) -> CutScope<'a> {
        CutScope {
            params: &PARAMS,
            allowed: Some(allowed),
            at,
        }
    }

    #[test]
    fn a_search_at_a_cut_reads_the_text_visible_there() {
        let mgr = history();
        let allowed = every();
        for field in ["", "body"] {
            let found = |q: &str, t: i64| {
                ids(mgr
                    .search_at("c", field, q, 10, at(&allowed, t))
                    .expect("search"))
            };
            assert_eq!(found("alpha", 15), ["d1", "d3"], "field {field:?}");
            assert_eq!(found("beta", 15), Vec::<String>::new());
            assert_eq!(found("alpha", 22), ["d3"]);
            assert_eq!(found("beta", 22), ["d1"]);
            assert_eq!(found("alpha", 40), ["d2"]);
        }
    }

    #[test]
    fn the_allowed_set_bounds_ended_versions() {
        let mgr = history();
        let allowed = HashSet::from(["d1".to_owned()]);
        let found = ids(mgr
            .search_at("c", "", "alpha", 10, at(&allowed, 15))
            .expect("search"));
        assert_eq!(found, ["d1"]);
    }

    #[test]
    fn a_score_scan_at_a_cut_lists_the_documents_held_there() {
        let mgr = history();
        let allowed = every();
        let mut scored = mgr
            .scan_all_with_scores_at("c", "", "alpha", at(&allowed, 15))
            .expect("scan");
        scored.sort_by(|a, b| a.0.cmp(&b.0));
        let names: Vec<&str> = scored.iter().map(|(id, _)| id.as_str()).collect();
        assert_eq!(names, ["d1", "d3"]);
        assert!(scored.iter().all(|(_, score)| *score > 0.0));
    }

    #[test]
    fn a_phrase_at_a_cut_matches_an_ended_version() {
        let mut mgr = FtsCollectionManager::new(test_governor());
        mgr.index_document_fields_at("c", "d1", &body("quick brown fox"), TextStamp::kept(10))
            .expect("index");
        mgr.index_document_fields_at("c", "d1", &body("slow green turtle"), TextStamp::kept(20))
            .expect("index");
        let allowed = HashSet::from(["d1".to_owned()]);
        let phrase = |words: &[&str], t: i64| {
            let terms: Vec<String> = words.iter().map(|w| (*w).to_owned()).collect();
            ids(mgr
                .phrase_search_at("c", "", &terms, 10, at(&allowed, t))
                .expect("phrase"))
        };
        assert_eq!(phrase(&["brown", "fox"], 15), ["d1"]);
        assert!(phrase(&["brown", "fox"], 25).is_empty());
        assert_eq!(phrase(&["green", "turtle"], 25), ["d1"]);
        assert!(phrase(&["green", "turtle"], 15).is_empty());
    }
}
