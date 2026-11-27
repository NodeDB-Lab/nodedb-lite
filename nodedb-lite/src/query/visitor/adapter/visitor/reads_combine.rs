// SPDX-License-Identifier: Apache-2.0

//! Plan combinators: join/aggregate/union/intersect/except/cte/subquery.

use nodedb_sql::{AggregateVisitArgs, JoinVisitArgs, SubqueryVisitArgs};

use crate::error::LiteError;
use crate::query::engine::LiteQueryEngine;
use crate::query::visitor::aggregate::lower_aggregate;
use crate::query::visitor::queries::{lower_join, lower_subquery};
use crate::query::visitor::set_ops::{lower_except, lower_intersect, lower_union};
use crate::storage::engine::StorageEngine;

use super::LiteFut;
use crate::query::visitor::cte::lower_cte;

pub(super) fn join<'a, S: StorageEngine + 'a>(
    engine: &'a LiteQueryEngine<S>,
    context: crate::query::statement_rows::ExecutionContext<'a>,
    args: JoinVisitArgs<'_>,
) -> Result<LiteFut<'a>, LiteError> {
    lower_join(engine, context, args)
}

pub(super) fn aggregate<'a, S: StorageEngine + 'a>(
    engine: &'a LiteQueryEngine<S>,
    context: crate::query::statement_rows::ExecutionContext<'a>,
    args: AggregateVisitArgs<'_>,
) -> Result<LiteFut<'a>, LiteError> {
    lower_aggregate(engine, context, args)
}

pub(super) fn union<'a, S: StorageEngine + 'a>(
    engine: &'a LiteQueryEngine<S>,
    context: crate::query::statement_rows::ExecutionContext<'a>,
    inputs: &[nodedb_sql::types::SqlPlan],
    distinct: bool,
) -> Result<LiteFut<'a>, LiteError> {
    lower_union(engine, context, inputs, distinct)
}

pub(super) fn intersect<'a, S: StorageEngine + 'a>(
    engine: &'a LiteQueryEngine<S>,
    context: crate::query::statement_rows::ExecutionContext<'a>,
    left: &nodedb_sql::types::SqlPlan,
    right: &nodedb_sql::types::SqlPlan,
    all: bool,
) -> Result<LiteFut<'a>, LiteError> {
    lower_intersect(engine, context, left, right, all)
}

pub(super) fn except<'a, S: StorageEngine + 'a>(
    engine: &'a LiteQueryEngine<S>,
    context: crate::query::statement_rows::ExecutionContext<'a>,
    left: &nodedb_sql::types::SqlPlan,
    right: &nodedb_sql::types::SqlPlan,
    all: bool,
) -> Result<LiteFut<'a>, LiteError> {
    lower_except(engine, context, left, right, all)
}

pub(super) fn cte<'a, S: StorageEngine + 'a>(
    engine: &'a LiteQueryEngine<S>,
    context: crate::query::statement_rows::ExecutionContext<'a>,
    definitions: &[(String, nodedb_sql::types::SqlPlan)],
    outer: &nodedb_sql::types::SqlPlan,
) -> Result<LiteFut<'a>, LiteError> {
    lower_cte(engine, context, definitions, outer)
}

pub(super) fn subquery<'a, S: StorageEngine + 'a>(
    engine: &'a LiteQueryEngine<S>,
    context: crate::query::statement_rows::ExecutionContext<'a>,
    args: SubqueryVisitArgs<'_>,
) -> Result<LiteFut<'a>, LiteError> {
    lower_subquery(engine, context, args)
}
