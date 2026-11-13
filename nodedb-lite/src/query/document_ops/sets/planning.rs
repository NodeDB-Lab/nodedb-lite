// SPDX-License-Identifier: Apache-2.0

//! Snapshot match decisions lowered to one document statement.

use super::actions::{MergeWrite, merge_mutation, plan_merge_write};
use crate::error::LiteError;
use crate::query::assignments::joined_row;
use crate::query::document_ops::unit::{DocumentMutation, DocumentTarget};
use crate::query::engine::LiteQueryEngine;
use crate::query::query_ops::joins::common::encoded_join_key;
use crate::query::scan_filter_convert::decode_scan_filters;
use crate::storage::engine::StorageEngine;
use nodedb_physical::physical_plan::document::merge_types::{MergeClauseKind, MergeClauseOp};
use nodedb_query::scan_filter::ScanFilter;
use nodedb_types::Value;
use std::collections::{HashMap, HashSet};

pub(crate) struct MergeRows<'a> {
    pub target_collection: &'a str,
    pub targets: &'a [(DocumentTarget, HashMap<String, Value>)],
    pub sources: &'a [HashMap<String, Value>],
    pub source_alias: &'a str,
    pub target_join_col: &'a str,
    pub source_join_col: &'a str,
    pub clauses: &'a [MergeClauseOp],
}

pub(crate) fn plan_merge_rows<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    request: MergeRows<'_>,
) -> Result<Vec<DocumentMutation>, LiteError> {
    let target_keys = vec![request.target_join_col.to_owned()];
    let source_keys = vec![request.source_join_col.to_owned()];
    let mut source_index: HashMap<Vec<u8>, Vec<usize>> = HashMap::new();
    for (index, source) in request.sources.iter().enumerate() {
        if let Some(key) = encoded_join_key(source, &source_keys)? {
            source_index.entry(key).or_default().push(index);
        }
    }
    let predicates = request
        .clauses
        .iter()
        .map(|clause| decode_scan_filters(&clause.extra_predicate))
        .collect::<Result<Vec<_>, _>>()?;
    let empty = HashMap::new();
    let crs = engine.crs_context();
    let mut matched_sources = HashSet::new();
    let mut mutations = Vec::new();
    for (id, target) in request.targets {
        let source_indices =
            encoded_join_key(target, &target_keys)?.and_then(|key| source_index.get(&key));
        if let Some(source_indices) = source_indices {
            let mut written = false;
            for index in source_indices {
                matched_sources.insert(*index);
                let source = &request.sources[*index];
                if let Some(write) = matching_write(
                    request.clauses,
                    &predicates,
                    MergeClauseKind::Matched,
                    target,
                    source,
                    request.source_alias,
                    &crs,
                )? && let Some(mutation) = merge_mutation(id.clone(), write)?
                {
                    if written {
                        return Err(LiteError::BadRequest {
                            detail: format!(
                                "MERGE source matches target identity {id:?} in '{}' more than once",
                                request.target_collection
                            ),
                        });
                    }
                    mutations.push(mutation);
                    written = true;
                }
            }
        } else if let Some(write) = matching_write(
            request.clauses,
            &predicates,
            MergeClauseKind::NotMatchedBySource,
            target,
            &empty,
            request.source_alias,
            &crs,
        )? && let Some(mutation) = merge_mutation(id.clone(), write)?
        {
            mutations.push(mutation);
        }
    }
    for (index, source) in request.sources.iter().enumerate() {
        if matched_sources.contains(&index) {
            continue;
        }
        if let Some(write) = matching_write(
            request.clauses,
            &predicates,
            MergeClauseKind::NotMatched,
            &empty,
            source,
            request.source_alias,
            &crs,
        )? {
            let id = match &write {
                MergeWrite::Insert(_) => DocumentTarget::Row,
                MergeWrite::Nothing => continue,
                MergeWrite::Update(_) | MergeWrite::Delete => {
                    return Err(LiteError::BadRequest {
                        detail: "MERGE unmatched source requires INSERT or DO NOTHING".into(),
                    });
                }
            };
            if let Some(mutation) = merge_mutation(id, write)? {
                mutations.push(mutation);
            }
        }
    }
    Ok(mutations)
}

fn matching_write(
    clauses: &[MergeClauseOp],
    predicates: &[Vec<ScanFilter>],
    kind: MergeClauseKind,
    target: &HashMap<String, Value>,
    source: &HashMap<String, Value>,
    alias: &str,
    crs: &nodedb_crs::CrsContext<'_>,
) -> Result<Option<MergeWrite>, LiteError> {
    let row = Value::Object(joined_row(target, source, alias));
    for (clause, predicate) in clauses.iter().zip(predicates) {
        if clause.kind == kind && ScanFilter::all_match_value(predicate, &row, crs)? {
            return plan_merge_write(&clause.action, target, source, alias, crs).map(Some);
        }
    }
    Ok(None)
}
