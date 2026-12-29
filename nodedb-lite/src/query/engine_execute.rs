//! Statement-local SQL execution, admission, and row-shape propagation.

use nodedb_sql::types::SqlPlan;
use nodedb_types::result::QueryResult;

use crate::engine::fts::coordinator::TextMutationPermit;
use crate::error::LiteError;
use crate::storage::engine::StorageEngine;

use super::engine::{LiteQueryEngine, plan_mutates_source};
use super::statement_rows::{ExecutionContext, RowShape, StatementResult};

impl<S: StorageEngine> LiteQueryEngine<S> {
    /// Compile local read RLS predicates for `collection`.
    pub(crate) fn rls_read_filters(
        &self,
        collection: &str,
    ) -> Result<Vec<nodedb_query::scan_filter::ScanFilter>, LiteError> {
        self.rls_policies
            .compile_read_filters(collection, &self.auth_context)
    }

    /// Compile local write RLS check for `(collection, op)`.
    pub(crate) fn rls_write_check(
        &self,
        collection: &str,
        op: crate::auth::RlsOp,
    ) -> Result<nodedb_types::RlsWriteCheck, LiteError> {
        self.rls_policies
            .compile_write_check(collection, op, &self.auth_context)
    }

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
        let mut result = self
            .execute_rows(
                plan,
                ExecutionContext {
                    permit,
                    ..ExecutionContext::default()
                },
            )
            .await?
            .result;
        // The statement's rows leave here, so no working key goes with them.
        super::visitor::working_keys::hide_working_columns(&mut result);
        super::visitor::select_list::show_select_list(plan, &mut result)?;
        super::visitor::output_names::show_relation_names(plan, &mut result);
        Ok(result)
    }

    pub(crate) async fn execute_rows(
        &self,
        plan: &SqlPlan,
        context: ExecutionContext<'_>,
    ) -> Result<StatementResult, LiteError> {
        let witness = if plan_mutates_source(plan) {
            self.fts_state.commits.check_readable()?;
            None
        } else {
            self.fts_state.commits.scoped_read_witness()?
        };

        if let Some(result) = super::statement_scan::bound_read(self, plan, &context)? {
            self.fts_state.commits.check_scoped_witness(witness)?;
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
        let vector_collection = match plan {
            SqlPlan::Scan { collection, .. } | SqlPlan::PointGet { collection, .. } => {
                Some(collection.as_str())
            }
            SqlPlan::RangeScan(plan) => Some(plan.collection.as_str()),
            SqlPlan::DocumentIndexLookup(plan) => Some(plan.collection.as_str()),
            _ => None,
        };
        let vector_primary = match vector_collection {
            #[cfg(feature = "vector")]
            Some(collection) => {
                super::document_ops::reads_vector_primary::declared(self, collection).await?
            }
            _ => false,
        };
        let mut shape = if vector_primary {
            RowShape::Relational
        } else if super::visitor::subquery_envelope::emits_envelope(plan, &result) {
            RowShape::NativeDocumentEnvelope
        } else {
            RowShape::for_plan(plan)
        };
        let projected_source = match plan {
            SqlPlan::PointGet {
                projection, engine, ..
            } => Some((
                projection.as_slice(),
                if vector_primary {
                    RowShape::Relational
                } else {
                    RowShape::from_engine(*engine)
                },
            )),
            SqlPlan::RangeScan(plan) => {
                let source_shape =
                    if vector_primary || super::document_ops::is_strict(self, &plan.collection) {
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
        self.fts_state.commits.check_scoped_witness(witness)?;
        Ok(StatementResult { result, shape })
    }
}
