// SPDX-License-Identifier: Apache-2.0
use super::UpdateValue;
use crate::error::LiteError;
use crate::query::assignments::{joined_row, literal_updates, resolve_updates};
use nodedb_crs::CrsContext;
use nodedb_physical::physical_plan::document::merge_types::MergeActionOp;
use nodedb_types::value::Value;
use std::collections::HashMap;

/// Resolve a parallel (columns, values) pair into a field map, evaluating each
/// value against the source row.
///
/// `UpdateValue::Literal` arms decode the pre-encoded msgpack directly.
/// `UpdateValue::Expr` arms (e.g. `s.new_embedding`, `s.qty * 2`) evaluate
/// against the source fields keyed `"<source_alias>.<field>"`, as on Origin.
/// There is no target row for an insert, so a bare column is NULL. The result
/// is stored under the *target* column name.
fn build_insert_map(
    columns: &[String],
    values: &[UpdateValue],
    source_val: &HashMap<String, Value>,
    source_alias: &str,
    crs: &CrsContext<'_>,
) -> Result<HashMap<String, Value>, LiteError> {
    let source = Value::Object(joined_row(&HashMap::new(), source_val, source_alias));
    let assignments: Vec<(String, UpdateValue)> = columns
        .iter()
        .cloned()
        .zip(values.iter().cloned())
        .collect();
    resolve_updates(&assignments, &source, crs)
}

/// One MERGE arm's write for one row, resolved before any row is written.
pub(in crate::query) enum MergeWrite {
    /// Literal assignments resolved against the row's pre-image.
    Update(Vec<(String, UpdateValue)>),
    Delete,
    /// The inserted row, keyed by target column.
    Insert(HashMap<String, Value>),
    Nothing,
}

/// Resolve one MERGE arm against the matched rows. `target_val` is the
/// target row's pre-image, empty for `WHEN NOT MATCHED`. `source_val` is the
/// source row, empty for `WHEN NOT MATCHED BY SOURCE`. An UPDATE assignment
/// reads target fields by name and source fields as
/// `"<source_alias>.<field>"`.
pub(in crate::query) fn plan_merge_write(
    action: &MergeActionOp,
    target_val: &HashMap<String, Value>,
    source_val: &HashMap<String, Value>,
    source_alias: &str,
    crs: &CrsContext<'_>,
) -> Result<MergeWrite, LiteError> {
    Ok(match action {
        MergeActionOp::Update { updates } => {
            let row = Value::Object(joined_row(target_val, source_val, source_alias));
            MergeWrite::Update(literal_updates(resolve_updates(updates, &row, crs)?)?)
        }
        MergeActionOp::Delete => MergeWrite::Delete,
        MergeActionOp::Insert { columns, values } => MergeWrite::Insert(build_insert_map(
            columns,
            values,
            source_val,
            source_alias,
            crs,
        )?),
        MergeActionOp::DoNothing => MergeWrite::Nothing,
    })
}

/// Convert one resolved arm into the statement's typed source intent.
pub(in crate::query) fn merge_mutation(
    id: crate::query::document_ops::unit::DocumentTarget,
    write: MergeWrite,
) -> Result<Option<crate::query::document_ops::unit::DocumentMutation>, LiteError> {
    use crate::query::document_ops::unit::DocumentMutation;
    Ok(match write {
        MergeWrite::Update(updates) => Some(DocumentMutation::Update {
            id,
            updates,
            valid_time: Default::default(),
        }),
        MergeWrite::Delete => Some(DocumentMutation::Delete { id }),
        MergeWrite::Insert(fields) => Some(DocumentMutation::Insert {
            id,
            body: zerompk::to_msgpack_vec(&Value::Object(fields)).map_err(|error| {
                LiteError::Serialization {
                    detail: format!("encode MERGE insert: {error}"),
                }
            })?,
            if_absent: false,
            valid_time: Default::default(),
        }),
        MergeWrite::Nothing => None,
    })
}
