// SPDX-License-Identifier: Apache-2.0
//! Scalar cross join: a WHERE scalar subquery's value on each outer row.
//!
//! The right side is the subquery. One right row attaches its value to
//! every left row. Zero right rows attach NULL, so each left row passes
//! alone. More than one right row fails the statement with SQLSTATE
//! `21000`.

use std::collections::HashMap;

use nodedb_physical::physical_plan::SCALAR_CROSS_JOIN;
use nodedb_sql::types::JoinType;
use nodedb_types::value::Value;

use crate::error::LiteError;

/// The message of a scalar subquery that returns more than one row.
const MANY_ROWS: &str = "more than one row returned by a subquery used as an expression";

/// The physical join name the executors read for `join_type`.
pub(crate) fn physical_join_type(join_type: JoinType) -> &'static str {
    match join_type {
        JoinType::ScalarCross => SCALAR_CROSS_JOIN,
        other => other.as_str(),
    }
}

/// Whether the physical join name `join_type` is a scalar cross join.
pub(crate) fn is_scalar_cross(join_type: &str) -> bool {
    join_type == SCALAR_CROSS_JOIN
}

/// Whether a join of the physical name `join_type` emits one relation's
/// rows alone: a semi, anti or scalar cross join.
pub(crate) fn emits_relation_rows(join_type: &str) -> bool {
    super::null_aware::emits_left_only(join_type) || is_scalar_cross(join_type)
}

/// Whether a join of the physical name `join_type` emits a left row that
/// no right row matches: a left, full or anti join, or a scalar cross join
/// over an empty scalar side.
pub(super) fn emits_unmatched_left(join_type: &str) -> bool {
    matches!(join_type, "left" | "full" | "anti" | SCALAR_CROSS_JOIN)
}

/// Refuse a scalar side `right` of more than one row when `join_type` is a
/// scalar cross join.
pub(super) fn check_scalar_side(
    join_type: &str,
    right: &[HashMap<String, Value>],
) -> Result<(), LiteError> {
    if is_scalar_cross(join_type) {
        check_scalar_rows(right)?;
    }
    Ok(())
}

/// Refuse the rows `rows` of a scalar subquery when they number more than
/// one. SQLSTATE `21000`.
pub(crate) fn check_scalar_rows(rows: &[HashMap<String, Value>]) -> Result<(), LiteError> {
    if rows.len() > 1 {
        return Err(LiteError::CardinalityViolation {
            detail: MANY_ROWS.into(),
        });
    }
    Ok(())
}
