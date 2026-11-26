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

use super::join_star::expand_join_projection;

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
