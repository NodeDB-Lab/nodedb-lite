//! Sequential materialization of statement-local CTE definitions.

use nodedb_sql::types::SqlPlan;

use crate::error::LiteError;
use crate::query::engine::LiteQueryEngine;
use crate::query::statement_rows::ExecutionContext;
use crate::storage::engine::StorageEngine;

use super::adapter::LiteFut;

pub(super) fn lower_cte<'a, S: StorageEngine + 'a>(
    engine: &'a LiteQueryEngine<S>,
    mut context: ExecutionContext<'a>,
    definitions: &[(String, SqlPlan)],
    outer: &SqlPlan,
) -> Result<LiteFut<'a>, LiteError> {
    let definitions = definitions.to_vec();
    let outer = outer.clone();
    Ok(Box::pin(async move {
        for (name, plan) in definitions {
            let mut result = engine
                .execute_rows(&plan, context.clone())
                .await?
                .relational()?;
            // A reference to the CTE reads its SELECT-list columns alone.
            super::select_list::show_select_list(&plan, &mut result)?;
            context.rows = context.rows.bind(name, result);
        }
        engine.execute_rows(&outer, context).await?.relational()
    }))
}
