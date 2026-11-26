// SPDX-License-Identifier: BUSL-1.1

//! Row assignments accepted by private native collection preparation.

use super::types::CrdtField;

/// One row write of a unit.
#[derive(Debug, Clone, Copy)]
pub enum CrdtUnitWrite<'a> {
    /// Replace the row's scalar fields with exactly these, as `upsert` does.
    Upsert(&'a [CrdtField<'a>]),
    /// Merge scalar fields while retaining unassigned fields.
    SetFields(&'a [CrdtField<'a>]),
    /// Remove these scalar fields while retaining the others. An absent row stays absent.
    RemoveFields(&'a [&'a str]),
    /// Remove the row. An absent row stays absent.
    Delete,
}

#[cfg(test)]
#[path = "prepared_scalar_tests.rs"]
mod tests;
