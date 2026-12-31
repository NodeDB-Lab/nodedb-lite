// SPDX-License-Identifier: Apache-2.0

//! Pure field/assignment helpers for native document mutations.

use std::collections::HashMap;

use nodedb_physical::physical_plan::UpdateValue;
use nodedb_types::Value;

use crate::error::LiteError;

use super::super::field_rules::SchemalessFieldRules;
use super::request::DocumentMutation;

/// The names an assignment list assigns. Empty when `rules` judge no field,
/// so a collection with no declared column allocates nothing.
pub(super) fn assigned_names<'a>(
    rules: &SchemalessFieldRules,
    updates: &'a [(String, UpdateValue)],
) -> Vec<&'a str> {
    if rules.is_empty() {
        return Vec::new();
    }
    updates.iter().map(|(name, _)| name.as_str()).collect()
}

/// Refuse a statement that assigns a generated column, whether or not a row
/// matches it.
pub(super) fn refuse_generated_assignments(
    rules: &SchemalessFieldRules,
    mutations: &[DocumentMutation],
) -> Result<(), LiteError> {
    if !rules.has_generated() {
        return Ok(());
    }
    for mutation in mutations {
        let updates = match mutation {
            DocumentMutation::Update { updates, .. } => updates,
            DocumentMutation::Upsert {
                on_conflict_updates,
                ..
            } => on_conflict_updates,
            DocumentMutation::Put { .. }
            | DocumentMutation::Insert { .. }
            | DocumentMutation::Delete { .. } => continue,
        };
        rules.refuse_assigned_generated(updates.iter().map(|(name, _)| name.as_str()))?;
    }
    Ok(())
}

/// The fields of a public row object.
pub(super) fn object_fields(row: &Value) -> Option<&HashMap<String, Value>> {
    match row {
        Value::Object(fields) => Some(fields),
        _ => None,
    }
}
