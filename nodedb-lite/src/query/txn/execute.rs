// SPDX-License-Identifier: Apache-2.0

//! One statement of a transaction block, from planning to staged execution.

use nodedb_types::result::QueryResult;
use nodedb_types::value::Value;

use crate::error::{LiteError, TxnError};
use crate::query::ddl::dispatch::claims_ddl;
use crate::query::engine::{LiteQueryEngine, plan_mutates_source};
use crate::query::kv_ops::source::WRITE_ORDER;
use crate::query::statement_rows::ExecutionContext;
use crate::storage::engine::StorageEngine;

use super::control::TxnControl;
use super::routing;
use super::stage::TxnStage;

/// The command tag of a transaction-control statement.
pub(crate) fn command(control: &TxnControl) -> &'static str {
    match control {
        TxnControl::Begin(_) => "BEGIN",
        TxnControl::Commit => "COMMIT",
        TxnControl::Rollback => "ROLLBACK",
        TxnControl::Savepoint(_) => "SAVEPOINT",
        TxnControl::Release(_) => "RELEASE SAVEPOINT",
        TxnControl::RollbackTo(_) => "ROLLBACK TO SAVEPOINT",
    }
}

/// The refusal of `control` at an entry point with no session state.
pub(crate) fn requires_session(control: &TxnControl) -> LiteError {
    TxnError::RequiresSession {
        statement: command(control).to_owned(),
    }
    .into()
}

/// The empty result a transaction-control statement reports under `tag`.
pub(crate) fn command_result(tag: &str) -> QueryResult {
    QueryResult {
        command: Some(tag.to_owned()),
        ..QueryResult::empty()
    }
}

impl<S: StorageEngine> LiteQueryEngine<S> {
    /// Run `sql`, which is not transaction control, inside the block `stage`.
    ///
    /// Schemaless document, strict, columnar-family, KV and vector-primary
    /// writes stage into the block, `TRUNCATE` and set writes included.
    /// Array writes and every DDL statement are refused with SQLSTATE
    /// `25001` before they run. Reads see the block's own writes.
    pub(crate) async fn execute_in_block(
        &self,
        stage: &mut TxnStage,
        sql: &str,
        params: &[Value],
    ) -> Result<QueryResult, LiteError> {
        stage.drive();
        if claims_ddl(sql) {
            routing::refuse_ddl(sql)?;
            // A read the DDL dispatcher answers merges the block's writes too.
            if let Some(result) = in_scope(stage, self.try_handle_ddl(sql)).await? {
                return result;
            }
        }
        let (plans, catalog) = self.plan_statement(sql, params).await?;
        let engine_of = |name: &str| catalog.engine_of(name);
        for plan in &plans {
            routing::admit_plan(plan, &engine_of)?;
        }
        let mut result = QueryResult::empty();
        for plan in &plans {
            if plan_mutates_source(plan) {
                stage.admit(self).await?;
            }
            let rows = self.execute_rows(
                plan,
                ExecutionContext {
                    permit: stage.permit(),
                    txn: Some(stage.block()),
                    ..ExecutionContext::default()
                },
            );
            result = in_scope(stage, rows).await??.result;
            // The statement's rows leave here, so no working key goes with them.
            crate::query::visitor::working_keys::hide_working_columns(&mut result);
            crate::query::visitor::output_names::show_relation_names(plan, &mut result);
        }
        Ok(result)
    }
}

/// Run `statement` of the block `stage`.
///
/// Once the block holds the KV write-order lock, the statement runs under
/// it with the block in scope. Its KV, sorted-index and text reads then
/// merge the block's writes, and its KV writes stage there.
async fn in_scope<F: std::future::Future>(
    stage: &TxnStage,
    statement: F,
) -> Result<F::Output, LiteError> {
    Ok(match stage.write_order()? {
        Some(order) => {
            super::scope::scope(stage.block_arc(), WRITE_ORDER.scope(order, statement)).await
        }
        None => statement.await,
    })
}
