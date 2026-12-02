// SPDX-License-Identifier: Apache-2.0
//! Opening the two sides of a SQL join as qualified join inputs.

use nodedb_sql::types::SqlPlan;
use nodedb_sql::types::query::Projection;

use crate::error::LiteError;
use crate::query::engine::LiteQueryEngine;
use crate::query::query_ops::lateral_columns::InnerColumns;
use crate::query::statement_rows::{ExecutionContext, RowShape};
use crate::storage::engine::StorageEngine;

use super::join_input::JoinInput;

/// The plans of a join, the columns a side's SELECT list shows, and the
/// physical join name.
pub(super) struct JoinOpen<'a> {
    pub(super) left: &'a SqlPlan,
    pub(super) right: &'a SqlPlan,
    pub(super) left_shown: Option<&'a InnerColumns>,
    pub(super) right_shown: Option<&'a InnerColumns>,
    pub(super) join_type: &'a str,
    pub(super) projection: &'a [Projection],
}

/// Runs both sides and builds their join inputs. Each input holds its
/// catalog declaration and the columns its SELECT list exposes.
pub(super) async fn open_inputs<'a, S: StorageEngine>(
    engine: &'a LiteQueryEngine<S>,
    context: ExecutionContext<'a>,
    sides: JoinOpen<'_>,
) -> Result<(JoinInput, JoinInput), LiteError> {
    let JoinOpen {
        left,
        right,
        left_shown,
        right_shown,
        join_type,
        projection,
    } = sides;
    let bindings = context.rows.clone();
    // A WHERE subquery's join keeps each schemaless row's stored
    // document, so a star over its rows emits the plain read's envelope.
    let keeps_documents = super::subquery_envelope::keeps_documents(join_type, projection);
    let left_raw = engine.execute_rows(left, context.clone()).await?;
    let left_identity = super::subquery_envelope::envelope_identity(&left_raw);
    let left_result = super::subquery_envelope::open_side(left_raw, keeps_documents)?;
    let right_result = engine.execute_rows(right, context).await?.relational()?;
    // The catalog decides whether a side is closed and its column order.
    let left_declared =
        super::side_catalog::side_declared(engine, &bindings, left, &left_result.columns).await?;
    let right_declared =
        super::side_catalog::side_declared(engine, &bindings, right, &right_result.columns).await?;

    let mut left_input = JoinInput::new(left, left_result, RowShape::Relational)?;
    left_input.set_envelope_identity(left_identity);
    left_input.declare(left_declared);
    let mut right_input = JoinInput::new(right, right_result, RowShape::Relational)?;
    right_input.declare(right_declared);
    for (input, shown) in [
        (&mut left_input, left_shown),
        (&mut right_input, right_shown),
    ] {
        if let Some(shown) = shown {
            input.expose(shown, &engine.crs_context())?;
        }
    }
    Ok((left_input, right_input))
}
