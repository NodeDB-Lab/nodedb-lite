// SPDX-License-Identifier: Apache-2.0
//! `QueryOp::LateralTopK` and `QueryOp::LateralLoop` for the Lite physical
//! visitor.
//!
//! Each op's fields are cloned into the returned future, which runs the
//! LATERAL join and its ON subqueries.

use nodedb_physical::physical_plan::query::JoinProjection;
use nodedb_physical::physical_plan::{LateralOnSubquery, PhysicalPlan, SortKeySpec};
use nodedb_types::{QualifiedCollection, SystemTimeScope};

use crate::query::engine::LiteQueryEngine;
use crate::query::query_ops::lateral_loop::{LateralLoopSpec, execute_lateral_loop};
use crate::query::query_ops::lateral_top_k::{LateralTopKSpec, execute_lateral_top_k};
use crate::storage::engine::StorageEngine;

use super::LitePhysicalFut;

/// The fields of a `QueryOp::LateralTopK`.
pub(super) struct TopKOp<'b> {
    pub outer_plan: &'b PhysicalPlan,
    pub outer_alias: &'b str,
    pub inner_collection: &'b QualifiedCollection,
    pub inner_filters: &'b [u8],
    pub inner_rls_filters: &'b [u8],
    pub inner_order_by: &'b [SortKeySpec],
    pub inner_limit: &'b usize,
    pub inner_computed: &'b [u8],
    pub correlation_keys: &'b [(String, String)],
    pub lateral_alias: &'b str,
    pub projection: &'b [JoinProjection],
    pub join_filters: &'b [u8],
    pub on_subqueries: &'b [LateralOnSubquery],
    pub left_join: &'b bool,
    pub inner_system_time: &'b SystemTimeScope,
}

/// The fields of a `QueryOp::LateralLoop`.
pub(super) struct LoopOp<'b> {
    pub outer_plan: &'b PhysicalPlan,
    pub outer_alias: &'b str,
    pub inner_collection: &'b QualifiedCollection,
    pub inner_filters: &'b [u8],
    pub inner_rls_filters: &'b [u8],
    pub inner_order_by: &'b [SortKeySpec],
    pub inner_limit: &'b usize,
    pub inner_computed: &'b [u8],
    pub correlation_predicates: &'b [(String, String)],
    pub lateral_alias: &'b str,
    pub projection: &'b [JoinProjection],
    pub join_filters: &'b [u8],
    pub on_subqueries: &'b [LateralOnSubquery],
    pub left_join: &'b bool,
    pub outer_row_cap: &'b usize,
    pub inner_system_time: &'b SystemTimeScope,
}

/// The future of a LATERAL top-K join.
pub(super) fn top_k<'a, S: StorageEngine + 'a>(
    engine: &'a LiteQueryEngine<S>,
    op: TopKOp<'_>,
) -> LitePhysicalFut<'a> {
    let outer_plan = op.outer_plan.clone();
    let outer_alias = op.outer_alias.to_owned();
    let inner_collection = op.inner_collection.clone();
    let inner_filters = op.inner_filters.to_vec();
    let inner_rls_filters = op.inner_rls_filters.to_vec();
    let inner_order_by = op.inner_order_by.to_vec();
    let inner_limit = *op.inner_limit;
    let inner_computed = op.inner_computed.to_vec();
    let correlation_keys = op.correlation_keys.to_vec();
    let lateral_alias = op.lateral_alias.to_owned();
    let projection = op.projection.to_vec();
    let join_filters = op.join_filters.to_vec();
    let on_subqueries = op.on_subqueries.to_vec();
    let left_join = *op.left_join;
    let inner_scope = *op.inner_system_time;
    Box::pin(async move {
        execute_lateral_top_k(
            engine,
            &outer_plan,
            LateralTopKSpec {
                outer_alias: &outer_alias,
                inner_collection: inner_collection.as_str(),
                inner_filters: &inner_filters,
                inner_rls_filters: &inner_rls_filters,
                inner_order_by: &inner_order_by,
                inner_limit,
                inner_computed: &inner_computed,
                correlation_keys: &correlation_keys,
                lateral_alias: &lateral_alias,
                projection: &projection,
                join_filters: &join_filters,
                on_subqueries: &on_subqueries,
                left_join,
            },
            inner_scope,
        )
        .await
    })
}

/// The future of a LATERAL nested-loop join.
pub(super) fn nested_loop<'a, S: StorageEngine + 'a>(
    engine: &'a LiteQueryEngine<S>,
    op: LoopOp<'_>,
) -> LitePhysicalFut<'a> {
    let outer_plan = op.outer_plan.clone();
    let outer_alias = op.outer_alias.to_owned();
    let inner_collection = op.inner_collection.clone();
    let inner_filters = op.inner_filters.to_vec();
    let inner_rls_filters = op.inner_rls_filters.to_vec();
    let inner_order_by = op.inner_order_by.to_vec();
    let inner_limit = *op.inner_limit;
    let inner_computed = op.inner_computed.to_vec();
    let correlation_predicates = op.correlation_predicates.to_vec();
    let lateral_alias = op.lateral_alias.to_owned();
    let projection = op.projection.to_vec();
    let join_filters = op.join_filters.to_vec();
    let on_subqueries = op.on_subqueries.to_vec();
    let left_join = *op.left_join;
    let outer_row_cap = *op.outer_row_cap;
    let inner_scope = *op.inner_system_time;
    Box::pin(async move {
        execute_lateral_loop(
            engine,
            &outer_plan,
            LateralLoopSpec {
                outer_alias: &outer_alias,
                inner_collection: inner_collection.as_str(),
                inner_filters: &inner_filters,
                inner_rls_filters: &inner_rls_filters,
                inner_order_by: &inner_order_by,
                inner_limit,
                inner_computed: &inner_computed,
                correlation_predicates: &correlation_predicates,
                lateral_alias: &lateral_alias,
                projection: &projection,
                join_filters: &join_filters,
                on_subqueries: &on_subqueries,
                left_join,
                outer_row_cap,
            },
            inner_scope,
        )
        .await
    })
}
