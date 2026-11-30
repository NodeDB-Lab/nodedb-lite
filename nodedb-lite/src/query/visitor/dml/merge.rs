// SPDX-License-Identifier: Apache-2.0

//! `MERGE` lowering.

use nodedb_physical::physical_plan::document::merge_types::{
    MergeActionOp, MergeClauseKind, MergeClauseOp,
};
use nodedb_sql::MergeVisitArgs;
use nodedb_sql::types::plan::{MergeClauseKind as SqlMergeKind, MergePlanAction, MergePlanClause};

use crate::error::LiteError;
use crate::query::assignments::convert_assignments_with_source;
use crate::query::document_ops::sets::{MergeRows, plan_merge_rows};
use crate::query::engine::LiteQueryEngine;
use crate::query::scan_filter_convert::encode_scan_filters;
use crate::storage::engine::StorageEngine;

use crate::query::visitor::adapter::LiteFut;

// ── Merge ────────────────────────────────────────────────────────────────────

/// `MERGE INTO target USING source ON ... WHEN ...`
///
/// An UPDATE arm evaluates against the matched target row, with source
/// fields readable as `<source_alias>.<field>`. Every arm's write is
/// resolved before the first one applies, so an assignment that fails
/// leaves every row unchanged.
pub(in crate::query::visitor) fn lower_merge<'a, S: StorageEngine + 'a>(
    engine: &'a LiteQueryEngine<S>,
    context: crate::query::statement_rows::ExecutionContext<'a>,
    args: MergeVisitArgs<'_>,
) -> Result<LiteFut<'a>, LiteError> {
    let returning = args.returning.cloned();
    let permit = context.permit.ok_or_else(|| LiteError::Unsupported {
        detail: "source mutation requires SQL admission".into(),
    })?;
    let MergeVisitArgs {
        target,
        source,
        target_join_col,
        source_join_col,
        source_alias,
        clauses,
        ..
    } = args;
    let target = target.to_string();
    let source = source.clone();
    let t_join = target_join_col.to_string();
    let s_join = source_join_col.to_string();
    let alias = source_alias.to_string();
    let phys_clauses = convert_merge_clauses(clauses, std::slice::from_ref(&alias))?;

    Ok(Box::pin(async move {
        engine
            .field_rules(&target)
            .await?
            .refuse_merge_generated(&phys_clauses)?;
        let source_result = engine.execute_rows(&source, context).await?.relational()?;
        let source_maps = crate::query::query_ops::joins::common::rows_to_maps(source_result);
        // The target rows include the block's own writes.
        super::set_target::run(
            engine,
            permit,
            super::set_target::SetWrite {
                collection: &target,
                command: "MERGE",
                returning: returning.as_ref(),
                reads_targets: true,
            },
            |targets| {
                plan_merge_rows(
                    engine,
                    MergeRows {
                        targets,
                        sources: &source_maps,
                        source_alias: &alias,
                        target_join_col: &t_join,
                        source_join_col: &s_join,
                        clauses: &phys_clauses,
                    },
                )
            },
        )
        .await
    }))
}

/// Convert MERGE arms. A column qualified by a name in `source_refs` reads
/// the source row.
pub(super) fn convert_merge_clauses(
    clauses: &[MergePlanClause],
    source_refs: &[String],
) -> Result<Vec<MergeClauseOp>, LiteError> {
    clauses
        .iter()
        .map(|clause| convert_one_clause(clause, source_refs))
        .collect()
}

pub(super) fn convert_one_clause(
    clause: &MergePlanClause,
    source_refs: &[String],
) -> Result<MergeClauseOp, LiteError> {
    let kind = match clause.kind {
        SqlMergeKind::Matched => MergeClauseKind::Matched,
        SqlMergeKind::NotMatched => MergeClauseKind::NotMatched,
        SqlMergeKind::NotMatchedBySource => MergeClauseKind::NotMatchedBySource,
    };
    let action = convert_merge_action(&clause.action, source_refs)?;
    Ok(MergeClauseOp {
        kind,
        extra_predicate: encode_scan_filters(&clause.extra_predicate)?,
        action,
    })
}

pub(super) fn convert_merge_action(
    action: &MergePlanAction,
    source_refs: &[String],
) -> Result<MergeActionOp, LiteError> {
    match action {
        MergePlanAction::Update { assignments } => {
            let updates = convert_assignments_with_source(assignments, source_refs)?;
            Ok(MergeActionOp::Update { updates })
        }
        MergePlanAction::Delete => Ok(MergeActionOp::Delete),
        MergePlanAction::Insert { columns, values } => {
            // Literal values are pre-encoded; source-referencing expressions
            // (`s.new_embedding`, `s.qty * 2`) are carried as `UpdateValue::Expr`
            // and evaluated against the source row at apply time.
            let pairs: Vec<(String, nodedb_sql::types_expr::SqlExpr)> = columns
                .iter()
                .cloned()
                .zip(values.iter().cloned())
                .collect();
            let encoded = convert_assignments_with_source(&pairs, source_refs)?
                .into_iter()
                .map(|(_, value)| value)
                .collect();
            Ok(MergeActionOp::Insert {
                columns: columns.clone(),
                values: encoded,
            })
        }
        MergePlanAction::DoNothing => Ok(MergeActionOp::DoNothing),
    }
}

#[cfg(test)]
mod tests {
    use crate::query::document_ops::sets::{collect_ids_pub, fetch_document_value_pub};
    use crate::query::document_ops::writes::point_put;
    use crate::query::engine::test_engine;
    use nodedb_types::Value;
    use std::collections::HashMap;

    #[tokio::test]
    async fn merge_inserts_unmatched_schemaless_source_row()
    -> Result<(), Box<dyn std::error::Error>> {
        let engine = test_engine().await;
        engine.execute_sql("CREATE COLLECTION merge_target").await?;
        let fields = HashMap::from([
            ("id".into(), Value::String("source-1".into())),
            ("label".into(), Value::String("copied source".into())),
            ("quantity".into(), Value::Integer(7)),
        ]);
        let bytes = zerompk::to_msgpack_vec(&Value::Object(fields.clone()))?;
        point_put(&engine, "merge_source", "source-1", &bytes).await?;

        let result = engine
            .execute_sql(
                "MERGE INTO merge_target AS t \
             USING (SELECT id, label, quantity FROM merge_source) AS s \
             ON t.id = s.id \
             WHEN NOT MATCHED THEN INSERT (id, label, quantity) \
             VALUES (s.id, s.label, s.quantity)",
            )
            .await?;

        assert_eq!(result.rows_affected, 1);
        assert_eq!(result.command.as_deref(), Some("MERGE"));
        assert_eq!(
            collect_ids_pub(&engine, "merge_target").await?,
            vec!["source-1"]
        );
        let inserted = fetch_document_value_pub(&engine, "merge_target", "source-1").await?;
        assert_eq!(inserted.get("id"), fields.get("id"));
        assert_eq!(inserted.get("label"), fields.get("label"));
        assert_eq!(inserted.get("quantity"), fields.get("quantity"));
        Ok(())
    }
}
