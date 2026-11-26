// SPDX-License-Identifier: Apache-2.0

//! `UPDATE ... FROM` lowering.

use std::collections::HashMap;

use nodedb_crs::CrsContext;
use nodedb_sql::UpdateFromVisitArgs;
use nodedb_sql::types::SqlPlan;
use nodedb_sql::types::filter::Filter;
use nodedb_types::result::QueryResult;
use nodedb_types::value::Value;

use crate::error::LiteError;
use crate::query::assignments::{
    convert_assignments_with_source, joined_row, literal_updates, resolve_updates,
};
use crate::query::document_ops::unit::DocumentMutation;
use crate::query::engine::LiteQueryEngine;
use crate::query::query_ops::joins::common::encoded_join_key;
use crate::storage::engine::StorageEngine;

use crate::query::visitor::adapter::LiteFut;
use crate::query::visitor::scan_post::filter_mask;

// ── UpdateFrom ───────────────────────────────────────────────────────────────

/// `UPDATE target SET ... FROM source WHERE target.col = source.col`.
///
/// Each assignment evaluates against the matched target row, with source
/// fields readable by their qualified name. Every post-image is resolved
/// before the first write, so an assignment that fails leaves every row
/// unchanged.
pub(in crate::query::visitor) fn lower_update_from<'a, S: StorageEngine + 'a>(
    engine: &'a LiteQueryEngine<S>,
    context: crate::query::statement_rows::ExecutionContext<'a>,
    args: UpdateFromVisitArgs<'_>,
) -> Result<LiteFut<'a>, LiteError> {
    let returning = args.returning.cloned();
    let permit = context.permit.ok_or_else(|| LiteError::Unsupported {
        detail: "source mutation requires SQL admission".into(),
    })?;
    let UpdateFromVisitArgs {
        collection,
        engine: _,
        source,
        source_alias,
        target_join_col,
        source_join_col,
        assignments,
        target_filters,
        returning: _,
    } = args;
    let target = collection.to_string();
    let source_refs = source_refs(source_alias, source);
    let source_alias = source_alias.to_string();
    let source = source.clone();
    let t_join = target_join_col.to_string();
    let s_join = source_join_col.to_string();
    let updates = convert_assignments_with_source(assignments, &source_refs)?;
    let target_filters = target_filters.to_vec();

    Ok(Box::pin(async move {
        let source_result = engine.execute_rows(&source, context).await?.relational()?;
        let source_maps = crate::query::query_ops::joins::common::rows_to_maps(source_result);
        let plan =
            |targets: &super::set_target::TargetRows| -> Result<Vec<DocumentMutation>, LiteError> {
                let source_keys = [s_join];
                let target_keys = [t_join];
                let mut source_index = HashMap::new();
                for source in source_maps {
                    if let Some(key) = encoded_join_key(&source, &source_keys)? {
                        source_index.insert(key, source);
                    }
                }
                let crs = engine.crs_context();
                let mut mutations = Vec::new();
                for (id, target_row) in targets {
                    if !target_matches(target_row, &target_filters, &crs)? {
                        continue;
                    }
                    let Some(key) = encoded_join_key(target_row, &target_keys)? else {
                        continue;
                    };
                    let Some(source_row) = source_index.get(&key) else {
                        continue;
                    };
                    let row = update_from_row(target_row, source_row, &source_alias);
                    let updates =
                        literal_updates(resolve_updates(&updates, &Value::Object(row), &crs)?)?;
                    mutations.push(DocumentMutation::Update {
                        id: id.clone(),
                        updates,
                        valid_time: Default::default(),
                    });
                }
                Ok(mutations)
            };
        // The target rows include the block's own writes.
        super::set_target::run(
            engine,
            permit,
            super::set_target::SetWrite {
                collection: &target,
                command: "UPDATE",
                returning: returning.as_ref(),
                reads_targets: true,
            },
            plan,
        )
        .await
    }))
}

/// The names a column qualifier can use for the source relation. The
/// statement's name for the source comes first: it is the key prefix
/// [`joined_row`] gives each source field. A scan source also answers to its
/// alias and its collection.
fn source_refs(source_alias: &str, plan: &SqlPlan) -> Vec<String> {
    let scan_names: Vec<String> = match plan {
        SqlPlan::Scan {
            collection, alias, ..
        } => alias
            .iter()
            .cloned()
            .chain(std::iter::once(collection.clone()))
            .collect(),
        SqlPlan::TimeseriesScan(scan) => vec![scan.collection.clone()],
        _ => Vec::new(),
    };
    let mut refs = vec![source_alias.to_string()];
    refs.extend(scan_names.into_iter().filter(|name| name != source_alias));
    refs
}

/// Whether a target row satisfies the WHERE conjuncts that read only the
/// target. Every row passes when `filters` is empty.
fn target_matches(
    row: &HashMap<String, Value>,
    filters: &[Filter],
    crs: &CrsContext<'_>,
) -> Result<bool, LiteError> {
    if filters.is_empty() {
        return Ok(true);
    }
    let (columns, values): (Vec<String>, Vec<Value>) =
        row.iter().map(|(k, v)| (k.clone(), v.clone())).unzip();
    let single = QueryResult {
        columns,
        rows: vec![values],
        rows_affected: 0,
        command: None,
    };
    Ok(filter_mask(&single, filters, crs)?
        .first()
        .copied()
        .unwrap_or(false))
}

/// The row an `UPDATE ... FROM` assignment evaluates against: the
/// [`joined_row`], plus each source field the target lacks under its bare
/// name. An unqualified column the target does not hold names the source.
fn update_from_row(
    target: &HashMap<String, Value>,
    source: &HashMap<String, Value>,
    source_alias: &str,
) -> HashMap<String, Value> {
    let mut row = joined_row(target, source, source_alias);
    for (field, value) in source {
        row.entry(field.clone()).or_insert_with(|| value.clone());
    }
    row
}
