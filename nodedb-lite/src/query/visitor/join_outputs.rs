// SPDX-License-Identifier: Apache-2.0

//! The output columns of a join target list, evaluated entries included.
//!
//! The join executor reads each output column from one merged-row field. An
//! evaluated entry reads no single field. So a list that holds one makes the
//! join emit every merged field, and [`shape`] builds the list over them.

use std::collections::HashMap;

use nodedb_crs::CrsContext;
use nodedb_physical::physical_plan::query::JoinProjection;
use nodedb_query::expr::types::SqlExpr as QExpr;
use nodedb_sql::types::query::Projection;
use nodedb_sql::types_expr::SqlExpr;
use nodedb_types::result::QueryResult;
use nodedb_types::value::Value;

use crate::error::LiteError;

use crate::query::query_ops::lateral_columns::InnerColumns;

use super::join_input::{JoinInput, resolve_column};
use super::join_star::{expand_join_projection, join_star_order};

/// Lowers an evaluated entry over the merged row.
pub(super) type ConvertEntry<'a> = dyn Fn(&SqlExpr) -> Result<QExpr, LiteError> + 'a;

/// One output column of a join target list.
pub(super) enum JoinOutput {
    /// A merged-row field.
    Field(JoinProjection),
    /// An entry evaluated over the merged row.
    Evaluated { expr: QExpr, output: String },
}

impl JoinOutput {
    fn name(&self) -> &str {
        match self {
            Self::Field(column) => &column.output,
            Self::Evaluated { output, .. } => output,
        }
    }

    /// The merged-row field, for a field output.
    pub(super) fn into_field(self) -> Option<JoinProjection> {
        match self {
            Self::Field(column) => Some(column),
            Self::Evaluated { .. } => None,
        }
    }
}

/// The two sides of a join and the target list to resolve over them.
pub(super) struct JoinSides<'a> {
    pub(super) left: &'a JoinInput,
    pub(super) right: &'a JoinInput,
    pub(super) left_shown: Option<&'a InnerColumns>,
    pub(super) right_shown: Option<&'a InnerColumns>,
    pub(super) join_type: &'a str,
    pub(super) projection: &'a [Projection],
}

/// The output columns of a join: star columns, outer-source and key
/// resolution, and the working keys of a join with no target list.
pub(super) fn resolve_join_outputs(sides: JoinSides<'_>) -> Result<Vec<JoinOutput>, LiteError> {
    let JoinSides {
        left: left_input,
        right: right_input,
        left_shown,
        right_shown,
        join_type,
        projection,
    } = sides;
    // A semi or anti join emits only left rows, so a star lists only
    // the left side. A scalar cross or scalar left join emits the outer
    // rows with the scalar's value attached, so its star lists the outer
    // side alone. Its working keys still reach a later plan node.
    let left_only = crate::query::query_ops::joins::null_aware::emits_left_only(join_type);
    let star_left_only =
        crate::query::query_ops::joins::scalar_cross::emits_relation_rows(join_type);
    let mut star_sides = vec![left_input.star_columns(left_shown)];
    if !star_left_only {
        star_sides.push(right_input.star_columns(right_shown));
    }
    let shown_columns = join_star_order(&star_sides);
    // The SELECT list of a WHERE subquery's join names the one relation's
    // columns bare. Its rows key them `<relation>.<column>`.
    let resolve_output = |key: &str| {
        if left_only {
            left_input.resolve_key(key, "left")
        } else {
            resolve_column(left_input, right_input, key)
        }
    };
    let convert = |expr: &SqlExpr| {
        crate::query::expr_convert::convert_sql_expr_qualified(expr, &resolve_output)
    };
    let mut outputs = join_outputs(projection, &shown_columns, "JOIN", &convert)?;
    for output in &mut outputs {
        let JoinOutput::Field(column) = output else {
            continue;
        };
        let outer = [(left_input, left_shown), (right_input, right_shown)]
            .into_iter()
            .find_map(|(input, shown)| input.outer_source(shown?, &column.source));
        if let Some(outer) = outer {
            column.source = outer;
        } else if star_left_only
            && !left_input.fields.contains(&column.source)
            && let Ok(key) = resolve_output(&column.source)
        {
            // A column no row holds stays unresolved and reads NULL.
            column.source = key;
        }
    }
    if projection.is_empty() {
        // A join with no SELECT list feeds a later plan node, which can
        // read a working key, such as an outer scalar comparison over an
        // inner scalar's value. The response boundary hides them.
        let mut working = left_input.working_fields();
        if !left_only {
            working.extend(right_input.working_fields());
        }
        outputs.extend(working.into_iter().map(|key| {
            JoinOutput::Field(JoinProjection {
                source: key.clone(),
                output: key,
            })
        }));
    }
    Ok(outputs)
}

/// The projection the join executor emits and the outputs evaluated over
/// its merged rows. An evaluated entry reads no single field, so the join
/// then emits every merged field and the list is built over those rows.
pub(super) fn emitted_outputs(
    outputs: Vec<JoinOutput>,
    join_type: &str,
    projection: &[Projection],
    left_fields: &std::collections::HashSet<String>,
    left_identity: Option<&str>,
) -> (Vec<JoinProjection>, Option<Vec<JoinOutput>>) {
    let evaluates = outputs
        .iter()
        .any(|output| matches!(output, JoinOutput::Evaluated { .. }));
    if let Some(envelope) = super::subquery_envelope::envelope_projection(
        join_type,
        projection,
        left_fields,
        left_identity,
    ) {
        (envelope, None)
    } else if evaluates {
        (Vec::new(), Some(outputs))
    } else {
        let fields = outputs
            .into_iter()
            .filter_map(JoinOutput::into_field)
            .collect();
        (fields, None)
    }
}

/// `projection` as join outputs over merged rows whose star lists
/// `columns`. A renamed column reads its field. Any other computed entry
/// evaluates through `convert`.
pub(super) fn join_outputs(
    projection: &[Projection],
    columns: &[String],
    context: &str,
    convert: &ConvertEntry<'_>,
) -> Result<Vec<JoinOutput>, LiteError> {
    if projection.is_empty() {
        return Ok(expand_join_projection(projection, columns, context)?
            .into_iter()
            .map(JoinOutput::Field)
            .collect());
    }
    let mut outputs = Vec::with_capacity(projection.len());
    for item in projection {
        match item {
            Projection::Computed { expr, alias } if !matches!(expr, SqlExpr::Column { .. }) => {
                outputs.push(JoinOutput::Evaluated {
                    expr: convert(expr)?,
                    output: alias.clone(),
                });
            }
            other => outputs.extend(
                expand_join_projection(std::slice::from_ref(other), columns, context)?
                    .into_iter()
                    .map(JoinOutput::Field),
            ),
        }
    }
    Ok(outputs)
}

/// The rows of `result`, which hold every merged field, shaped to
/// `outputs`. A field the row lacks reads NULL.
pub(super) fn shape(
    result: QueryResult,
    outputs: &[JoinOutput],
    crs: &CrsContext<'_>,
) -> Result<QueryResult, LiteError> {
    let QueryResult {
        columns: merged,
        rows: merged_rows,
        rows_affected,
        command,
    } = result;
    let mut rows = Vec::with_capacity(merged_rows.len());
    for row in merged_rows {
        let fields: HashMap<String, Value> = merged.iter().cloned().zip(row).collect();
        let document = Value::Object(fields);
        let mut out = Vec::with_capacity(outputs.len());
        for output in outputs {
            out.push(match output {
                JoinOutput::Field(column) => match &document {
                    Value::Object(fields) => {
                        fields.get(&column.source).cloned().unwrap_or(Value::Null)
                    }
                    _ => Value::Null,
                },
                JoinOutput::Evaluated { expr, .. } => expr.eval(&document, crs)?,
            });
        }
        rows.push(out);
    }
    Ok(QueryResult {
        columns: outputs
            .iter()
            .map(|output| output.name().to_string())
            .collect(),
        rows,
        rows_affected,
        command,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn convert(expr: &SqlExpr) -> Result<QExpr, LiteError> {
        crate::query::expr_convert::convert_sql_expr_qualified(expr, &|key: &str| {
            Ok(key.to_string())
        })
    }

    #[test]
    fn an_evaluated_entry_reads_the_merged_row() {
        let projection = [
            Projection::Column("u.id".into()),
            Projection::Computed {
                expr: SqlExpr::BinaryOp {
                    left: Box::new(SqlExpr::Column {
                        table: Some("o".into()),
                        name: "amount".into(),
                    }),
                    op: nodedb_sql::types_expr::BinaryOp::Add,
                    right: Box::new(SqlExpr::Literal(nodedb_sql::types_expr::SqlValue::Int(1))),
                },
                alias: "next".into(),
            },
        ];
        let columns = ["u.id".to_string(), "o.amount".to_string()];
        let outputs = join_outputs(&projection, &columns, "JOIN", &convert).expect("outputs");
        let merged = QueryResult {
            columns: columns.to_vec(),
            rows: vec![vec![Value::String("u1".into()), Value::Integer(9)]],
            rows_affected: 0,
            command: None,
        };
        let shaped = shape(merged, &outputs, &CrsContext::builtin_only()).expect("shape");
        assert_eq!(shaped.columns, ["u.id", "next"]);
        assert_eq!(
            shaped.rows,
            [vec![Value::String("u1".into()), Value::Integer(10)]]
        );
    }
}
