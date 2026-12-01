// SPDX-License-Identifier: Apache-2.0
//! `QueryOp` arms with no single-node Lite execution path.
//!
//! Lite's own planner never builds these ops. Each one answers
//! `LiteError::Unsupported` if a plan carries it.

use crate::error::LiteError;

fn refuse(detail: &str) -> LiteError {
    LiteError::Unsupported {
        detail: detail.into(),
    }
}

/// `PartialAggregateState` is the map side of a distributed GROUP BY shuffle.
pub(super) fn partial_aggregate_state() -> LiteError {
    refuse(
        "PartialAggregateState is a distributed shuffle-map op; unsupported on the \
         single-node Lite engine",
    )
}

/// `Exchange` wraps data movement the coordinator resolves.
pub(super) fn exchange() -> LiteError {
    refuse(
        "Exchange is a coordinator-resolved data-movement wrapper; unsupported on the \
         single-node Lite engine",
    )
}

/// `ProviderScan` is a catalog scan the coordinator materializes.
pub(super) fn provider_scan() -> LiteError {
    refuse(
        "ProviderScan is coordinator-materialized catalog scan; unsupported on the \
         single-node Lite engine",
    )
}

/// `PostProcess` is the gather-then-relational-tail wrapper the coordinator
/// resolves onto a `ProviderScan`. Lite lowers `SqlPlan::Subquery` in the SQL
/// visitor instead, where the same filter, offset, sort, distinct, project
/// and limit tail runs against the materialized body.
pub(super) fn post_process() -> LiteError {
    refuse(
        "PostProcess is a coordinator-resolved subquery tail; unsupported on the \
         single-node Lite engine",
    )
}

/// Origin lowers a derived-table set operation to `SetOp` so the coordinator
/// can gather sharded children. Lite runs `SqlPlan::{Union, Intersect,
/// Except}` in the SQL visitor and never builds one.
pub(super) fn set_op() -> LiteError {
    refuse(
        "SetOp is a coordinator-resolved derived-table set operation; unsupported on the \
         single-node Lite engine",
    )
}

/// `UnbudgetedScan` is an Origin coordinator join-spill wrapper.
pub(super) fn unbudgeted_scan() -> LiteError {
    refuse(
        "UnbudgetedScan is an Origin coordinator join-spill wrapper; unsupported on the \
         single-node Lite engine",
    )
}

/// `ShuffleJoinConsume` consumes a cross-node shuffle join.
pub(super) fn shuffle_join_consume() -> LiteError {
    refuse(
        "ShuffleJoinConsume is a cross-node shuffle-join consumer; unsupported on the \
         single-node Lite engine",
    )
}

/// `ShuffleAggregateConsume` consumes a cross-node shuffle aggregate.
pub(super) fn shuffle_aggregate_consume() -> LiteError {
    refuse(
        "ShuffleAggregateConsume is a cross-node shuffle-aggregate consumer; unsupported \
         on the single-node Lite engine",
    )
}
