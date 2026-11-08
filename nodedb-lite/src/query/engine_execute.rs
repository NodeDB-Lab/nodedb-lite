//! Statement-local SQL execution, admission, and row-shape propagation.

use nodedb_sql::types::SqlPlan;
use nodedb_types::result::QueryResult;

use crate::engine::fts::coordinator::TextMutationPermit;
use crate::error::LiteError;
use crate::storage::engine::StorageEngine;

use super::engine::{LiteQueryEngine, plan_mutates_source};
use super::statement_rows::{ExecutionContext, RowShape, StatementResult};

impl<S: StorageEngine> LiteQueryEngine<S> {
    pub(in crate::query) async fn execute_plan(
        &self,
        plan: &SqlPlan,
    ) -> Result<QueryResult, LiteError> {
        if plan_mutates_source(plan) {
            let guard = self.fts_state.admit_mutation().await?;
            let result = self.execute_plan_admitted(plan, Some(guard.permit())).await;
            guard.finish(result)
        } else {
            self.execute_plan_admitted(plan, None).await
        }
    }

    pub(in crate::query) async fn execute_plan_admitted(
        &self,
        plan: &SqlPlan,
        permit: Option<&TextMutationPermit>,
    ) -> Result<QueryResult, LiteError> {
        Ok(self
            .execute_rows(
                plan,
                ExecutionContext {
                    permit,
                    ..ExecutionContext::default()
                },
            )
            .await?
            .result)
    }

    pub(crate) async fn execute_rows(
        &self,
        plan: &SqlPlan,
        context: ExecutionContext<'_>,
    ) -> Result<StatementResult, LiteError> {
        self.fts_state.commits.check_readable()?;

        if let Some(result) = super::statement_scan::bound_read(self, plan, &context)? {
            return Ok(StatementResult {
                result,
                shape: RowShape::Relational,
            });
        }
        super::statement_scan::guard_stored_leaf(plan, &context)?;
        let mut visitor = super::visitor::LiteVisitor {
            engine: self,
            context,
        };
        let mut result = nodedb_sql::dispatch(&mut visitor, plan)?.await?;
        let mut shape = RowShape::for_plan(plan);
        let projected_source = match plan {
            SqlPlan::PointGet {
                projection, engine, ..
            } => Some((projection.as_slice(), RowShape::from_engine(*engine))),
            SqlPlan::RangeScan(plan) => {
                let source_shape = if super::document_ops::is_strict(self, &plan.collection) {
                    RowShape::Relational
                } else {
                    RowShape::NativeDocumentEnvelope
                };
                shape = source_shape.projected(&plan.projection);
                Some((plan.projection.as_slice(), source_shape))
            }
            _ => None,
        };
        if let Some((projection, source_shape)) = projected_source {
            super::visitor::projection::project_scan_result_shaped(
                &mut result,
                projection,
                &[],
                &self.sequences,
                &self.crs_context(),
                source_shape,
            )?;
        }
        Ok(StatementResult { result, shape })
    }
}
