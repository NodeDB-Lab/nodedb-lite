// SPDX-License-Identifier: Apache-2.0

//! Per-row `bm25_score(field, query)` columns of a text read.
//!
//! A row the score's index holds scores the BM25 value of its match, or
//! `0.0` when the query does not match it. A row the index does not hold
//! scores `null`.

use std::collections::{HashMap, HashSet};

use nodedb_physical::physical_plan::TextScoreSpec;
use nodedb_types::text_search::TextSearchParams;
use nodedb_types::value::Value;

use crate::engine::fts::FtsCollectionManager;
use crate::engine::fts::manager::{BlockDocuments, BlockSearch, CutScope};
use crate::engine::fts::state::FtsState;
use crate::error::LiteError;
use crate::nodedb::lock_ext::LockExt;

/// One score column: its output alias and the score of every held document.
struct ScoreColumn {
    alias: String,
    scores: HashMap<String, f32>,
}

/// The score columns of one read, in spec order.
pub(super) struct ScoreColumns {
    columns: Vec<ScoreColumn>,
}

impl ScoreColumns {
    /// Score every document each spec's index holds. `admitted` restricts
    /// the documents to the rows the read admits.
    ///
    /// Inside a block, `staged` holds the rows the block wrote. Each scores
    /// from its staged text in place of its indexed version.
    pub(super) fn compute(
        fts_state: &FtsState,
        collection: &str,
        specs: &[TextScoreSpec],
        admitted: Option<&HashSet<String>>,
        staged: Option<&BlockDocuments>,
    ) -> Result<Self, LiteError> {
        Self::compute_with(fts_state, specs, |mgr, spec, params| {
            let field = spec.field.as_deref().unwrap_or("");
            match staged {
                Some(staged) => mgr.scan_all_with_scores_in_block(BlockSearch {
                    collection,
                    field,
                    query: &spec.query,
                    top_k: usize::MAX,
                    params,
                    allowed: admitted,
                    staged,
                }),
                None => mgr.scan_all_with_scores(collection, field, &spec.query, params, admitted),
            }
        })
    }

    /// [`Self::compute`] at system-time ordinal `at`: every document of
    /// `admitted` each spec's index holds at the cut.
    pub(super) fn compute_at(
        fts_state: &FtsState,
        collection: &str,
        specs: &[TextScoreSpec],
        admitted: &HashSet<String>,
        at: i64,
    ) -> Result<Self, LiteError> {
        Self::compute_with(fts_state, specs, |mgr, spec, params| {
            mgr.scan_all_with_scores_at(
                collection,
                spec.field.as_deref().unwrap_or(""),
                &spec.query,
                CutScope {
                    params,
                    allowed: Some(admitted),
                    at,
                },
            )
        })
    }

    /// One column per spec, each scored by `scan` under one manager lock.
    fn compute_with(
        fts_state: &FtsState,
        specs: &[TextScoreSpec],
        scan: impl Fn(
            &FtsCollectionManager,
            &TextScoreSpec,
            &TextSearchParams,
        ) -> Result<Vec<(String, f32)>, LiteError>,
    ) -> Result<Self, LiteError> {
        if specs.is_empty() {
            return Ok(Self {
                columns: Vec::new(),
            });
        }
        let mgr: &FtsCollectionManager = &fts_state.manager.lock_or_recover();
        let mut columns = Vec::with_capacity(specs.len());
        for spec in specs {
            let params = TextSearchParams {
                mode: spec.mode,
                fuzzy: spec.fuzzy,
            };
            columns.push(ScoreColumn {
                alias: spec.alias.clone(),
                scores: scan(mgr, spec, &params)?.into_iter().collect(),
            });
        }
        Ok(Self { columns })
    }

    /// The output column names, in spec order.
    pub(super) fn aliases(&self) -> impl Iterator<Item = String> + '_ {
        self.columns.iter().map(|c| c.alias.clone())
    }

    /// The position of the column named `alias`.
    pub(super) fn position(&self, alias: &str) -> Option<usize> {
        self.columns.iter().position(|c| c.alias == alias)
    }

    /// The score of `id` in column `column`. `None` when the column's index
    /// does not hold the document.
    pub(super) fn score(&self, column: usize, id: &str) -> Option<f32> {
        self.columns
            .get(column)
            .and_then(|c| c.scores.get(id).copied())
    }

    /// Every column's value for `id`, in spec order.
    pub(super) fn values(&self, id: &str) -> Vec<Value> {
        self.columns
            .iter()
            .map(|c| {
                c.scores
                    .get(id)
                    .map_or(Value::Null, |s| Value::Float(f64::from(*s)))
            })
            .collect()
    }

    /// Every document some column's index holds.
    pub(super) fn held_ids(&self) -> impl Iterator<Item = &String> + '_ {
        self.columns.iter().flat_map(|c| c.scores.keys())
    }
}
