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

// Encoded-size proxy. Container identity stays native and requires no JSON conversion.
pub(super) fn encoded_value_estimate(value: &loro::LoroValue) -> usize {
    match value {
        loro::LoroValue::Null | loro::LoroValue::Bool(_) => 1,
        loro::LoroValue::I64(_) | loro::LoroValue::Double(_) => 9,
        loro::LoroValue::String(value) => value.len().saturating_add(5),
        loro::LoroValue::Binary(value) => value.len().saturating_add(5),
        loro::LoroValue::Container(_) => 32,
        loro::LoroValue::List(values) => values.iter().fold(5usize, |bytes, value| {
            bytes.saturating_add(encoded_value_estimate(value))
        }),
        loro::LoroValue::Map(values) => values.iter().fold(5usize, |bytes, (key, value)| {
            bytes
                .saturating_add(key.len())
                .saturating_add(5)
                .saturating_add(encoded_value_estimate(value))
        }),
    }
}

#[cfg(test)]
#[path = "prepared_scalar_tests.rs"]
mod tests;
