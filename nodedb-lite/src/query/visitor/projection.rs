// SPDX-License-Identifier: Apache-2.0

//! Target-list projection for a materialized scan result.
//!
//! A scan returns every stored column. This step reshapes each row to the
//! SELECT list: named columns are picked, `Computed` expressions are
//! evaluated per row, and `CpComputed` expressions first resolve their
//! sequence accessors (`nextval` / `currval` / `setval`) against the engine's
//! registry. Later expressions read prior output aliases that do not shadow source columns.
//! Source column references retain their original row values.

use std::collections::HashSet;

use nodedb_crs::CrsContext;
use nodedb_physical::physical_plan::query::JoinProjection;
use nodedb_query::expr::types::SqlExpr as QExpr;
use nodedb_sql::types::query::{Projection, WindowSpec};
use nodedb_types::result::QueryResult;
use nodedb_types::value::Value;

use crate::error::LiteError;
use crate::query::expr_convert::{convert_sql_expr, convert_sql_expr_qualified};
use crate::query::statement_rows::{RowShape, StatementResult};
use crate::sequence::LiteSequenceRegistry;

/// Whether `p` is `*` or `<qualifier>.*`.
pub(crate) fn is_star(p: &Projection) -> bool {
    matches!(p, Projection::Star | Projection::QualifiedStar(_))
}

/// The output names of a target list for a path whose executor reshapes
/// rows by name (join, lateral, spatial, timeseries). A named column keeps
/// its name and a `Computed` item its alias; a star is inherited from the
/// source rows. A `CpComputed` item needs per-row sequence evaluation, which
/// only the scan path runs, so it is refused here.
pub(super) fn projection_names(
    projection: &[Projection],
    context: &str,
) -> Result<Vec<String>, LiteError> {
    let mut names = Vec::with_capacity(projection.len());
    for p in projection {
        match p {
            Projection::Column(name) => names.push(name.clone()),
            Projection::Computed { alias, .. } => names.push(alias.clone()),
            Projection::Star | Projection::QualifiedStar(_) => {}
            Projection::CpComputed { alias, .. } => {
                return Err(LiteError::BadRequest {
                    detail: format!(
                        "sequence accessor '{alias}' in a {context} target list is not \
                         supported on the Lite engine; select it from a plain scan"
                    ),
                });
            }
        }
    }
    Ok(names)
}

/// [`projection_names`] as same-named join projections.
pub(super) fn join_projections(
    projection: &[Projection],
    context: &str,
) -> Result<Vec<JoinProjection>, LiteError> {
    projection
        .iter()
        .filter(|item| !is_star(item))
        .map(|item| match item {
            Projection::Column(name) => Ok(JoinProjection {
                source: name.clone(),
                output: name.clone(),
            }),
            Projection::Computed {
                expr: nodedb_sql::types::SqlExpr::Column { table, name },
                alias,
            } => Ok(JoinProjection {
                source: table
                    .as_ref()
                    .map_or_else(|| name.clone(), |table| format!("{table}.{name}")),
                output: alias.clone(),
            }),
            _ => {
                let names = projection_names(std::slice::from_ref(item), context)?;
                let name = names
                    .first()
                    .cloned()
                    .ok_or_else(|| LiteError::BadRequest {
                        detail: format!("{context} projection has no output name"),
                    })?;
                Ok(JoinProjection {
                    source: name.clone(),
                    output: name,
                })
            }
        })
        .collect()
}

/// One SELECT-list item after conversion to the query-side expression form.
enum Item {
    /// A named column, with its qualifier stripped.
    Column { name: String, bare: String },
    /// Every scan column, in scan order. Over merged rows a qualified star
    /// keeps the columns under its `prefix`.
    Star { prefix: Option<String> },
    /// An expression evaluated against the row document.
    Expr { expr: QExpr, alias: String },
    /// An expression whose sequence accessors resolve before evaluation.
    SequenceExpr { expr: QExpr, alias: String },
}

/// Reshape `result` to `projection`. An empty list or a bare `*` leaves the
/// scan shape untouched.
///
/// A `Computed` item whose alias names a window spec is the column the
/// window pass already appended, read by name, never a call to evaluate.
/// This is Origin's rule: a window alias is served by its window spec.
#[cfg(test)]
pub(crate) fn project_scan_result(
    result: &mut QueryResult,
    projection: &[Projection],
    window_specs: &[WindowSpec],
    sequences: &LiteSequenceRegistry,
    crs: &CrsContext<'_>,
) -> Result<(), LiteError> {
    project_scan_result_shaped(
        result,
        projection,
        window_specs,
        sequences,
        crs,
        RowShape::Relational,
    )
}

pub(crate) fn project_scan_result_shaped(
    result: &mut QueryResult,
    projection: &[Projection],
    window_specs: &[WindowSpec],
    sequences: &LiteSequenceRegistry,
    crs: &CrsContext<'_>,
    mut shape: RowShape,
) -> Result<(), LiteError> {
    if projection.is_empty() || projection.iter().all(is_star) {
        return Ok(());
    }
    if shape != RowShape::Relational && projection.iter().any(is_star) {
        *result = StatementResult {
            result: std::mem::replace(result, QueryResult::empty()),
            shape,
        }
        .relational()?;
        shape = RowShape::Relational;
    }
    let merged = shape == RowShape::Relational && super::scan_post::is_merged_rows(&result.columns);
    // A qualified star over merged rows (`nodedb-sql` expands `SELECT *` over
    // an open outer LATERAL into `outer.*, inner.col`) emits qualified keys, so
    // named columns in the same tail must keep their qualifier too.
    let keep_qualified = merged
        && projection
            .iter()
            .any(|p| matches!(p, Projection::QualifiedStar(_)));
    let items = convert_items(projection, window_specs, merged)?;
    let scan_columns = std::mem::take(&mut result.columns);
    let star_reads = |prefix: &Option<String>, column: &str| {
        prefix
            .as_deref()
            .is_none_or(|prefix| column.starts_with(prefix))
    };

    let mut out_columns = Vec::with_capacity(items.len());
    for item in &items {
        match item {
            Item::Column { name, bare } => {
                out_columns.push(if keep_qualified {
                    name.clone()
                } else {
                    bare.clone()
                });
            }
            Item::Star { prefix } => out_columns.extend(
                scan_columns
                    .iter()
                    .filter(|column| star_reads(prefix, column.as_str()))
                    .cloned(),
            ),
            Item::Expr { alias, .. } | Item::SequenceExpr { alias, .. } => {
                out_columns.push(alias.clone())
            }
        }
    }

    let mut out_rows = Vec::with_capacity(result.rows.len());
    for row in std::mem::take(&mut result.rows) {
        let mut doc = shape.row_value(&scan_columns, &row)?;
        let source_aliases: HashSet<&str> = items
            .iter()
            .filter_map(|item| match item {
                Item::Expr { alias, .. } | Item::SequenceExpr { alias, .. }
                    if doc.get(alias).is_some() =>
                {
                    Some(alias.as_str())
                }
                _ => None,
            })
            .collect();
        let mut out = Vec::with_capacity(out_columns.len());
        for item in &items {
            match item {
                Item::Column { name, bare } => {
                    out.push(column_value(&scan_columns, &row, &doc, name, bare));
                }
                Item::Star { prefix } => out.extend(
                    scan_columns
                        .iter()
                        .zip(row.iter())
                        .filter(|(column, _)| star_reads(prefix, column.as_str()))
                        .map(|(_, value)| value.clone()),
                ),
                Item::Expr { expr, alias } => {
                    let value = expr.eval(&doc, crs)?;
                    if !source_aliases.contains(alias.as_str()) {
                        stamp_alias(&mut doc, alias, &value);
                    }
                    out.push(value);
                }
                Item::SequenceExpr { expr, alias } => {
                    let resolved = resolve_accessors(expr, &doc, sequences, crs)?;
                    let value = resolved.eval(&doc, crs)?;
                    if !source_aliases.contains(alias.as_str()) {
                        stamp_alias(&mut doc, alias, &value);
                    }
                    out.push(value);
                }
            }
        }
        out_rows.push(out);
    }

    result.columns = out_columns;
    result.rows = out_rows;
    Ok(())
}

/// The items of `projection`. Over a join's merged rows (`merged`), a
/// qualified column reference reads the merged-row key it names.
fn convert_items(
    projection: &[Projection],
    window_specs: &[WindowSpec],
    merged: bool,
) -> Result<Vec<Item>, LiteError> {
    let convert = |expr: &nodedb_sql::types_expr::SqlExpr| {
        if merged {
            convert_sql_expr_qualified(expr, &super::scan_post::merged_key)
        } else {
            convert_sql_expr(expr)
        }
    };
    let mut items = Vec::with_capacity(projection.len());
    for p in projection {
        items.push(match p {
            Projection::Computed { alias, .. }
                if window_specs.iter().any(|spec| spec.alias == *alias) =>
            {
                Item::Column {
                    name: alias.clone(),
                    bare: alias.clone(),
                }
            }
            Projection::Column(name) => Item::Column {
                name: name.clone(),
                bare: name.rsplit('.').next().unwrap_or(name).to_string(),
            },
            Projection::Star => Item::Star { prefix: None },
            // Over one relation's rows every column is the relation's own.
            Projection::QualifiedStar(qualifier) => Item::Star {
                prefix: merged.then(|| format!("{qualifier}.")),
            },
            Projection::Computed { expr, alias } => Item::Expr {
                expr: convert(expr)?,
                alias: alias.clone(),
            },
            Projection::CpComputed { expr, alias } => Item::SequenceExpr {
                expr: convert(expr)?,
                alias: alias.clone(),
            },
        });
    }
    Ok(items)
}

/// The value a column reference yields: a scan column by its exact name
/// first, then a document field by the full or the bare name.
fn column_value(
    scan_columns: &[String],
    row: &[Value],
    doc: &Value,
    name: &str,
    bare: &str,
) -> Value {
    if let Some(idx) = scan_columns.iter().position(|c| c == name || c == bare)
        && let Some(v) = row.get(idx)
    {
        return v.clone();
    }
    let Value::Object(fields) = doc else {
        return Value::Null;
    };
    fields
        .get(name)
        .or_else(|| fields.get(bare))
        .cloned()
        .unwrap_or(Value::Null)
}

fn stamp_alias(doc: &mut Value, alias: &str, value: &Value) {
    if let Value::Object(fields) = doc {
        fields.insert(alias.to_string(), value.clone());
    }
}

/// Replace every sequence accessor call in `expr` with the value the
/// registry hands back for the current row. Arguments resolve before the
/// call that holds them, and sibling calls run left to right.
fn resolve_accessors(
    expr: &QExpr,
    doc: &Value,
    sequences: &LiteSequenceRegistry,
    crs: &CrsContext<'_>,
) -> Result<QExpr, LiteError> {
    match expr {
        QExpr::Column(_) | QExpr::Literal(_) | QExpr::OldColumn(_) | QExpr::ExcludedColumn(_) => {
            Ok(expr.clone())
        }
        QExpr::BinaryOp { left, op, right } => Ok(QExpr::BinaryOp {
            left: Box::new(resolve_accessors(left, doc, sequences, crs)?),
            op: *op,
            right: Box::new(resolve_accessors(right, doc, sequences, crs)?),
        }),
        QExpr::Negate(inner) => Ok(QExpr::Negate(Box::new(resolve_accessors(
            inner, doc, sequences, crs,
        )?))),
        QExpr::Cast { expr, to_type } => Ok(QExpr::Cast {
            expr: Box::new(resolve_accessors(expr, doc, sequences, crs)?),
            to_type: *to_type,
        }),
        QExpr::Case {
            operand,
            when_thens,
            else_expr,
        } => Ok(QExpr::Case {
            operand: resolve_boxed(operand.as_deref(), doc, sequences, crs)?,
            when_thens: when_thens
                .iter()
                .map(|(when, then)| {
                    Ok((
                        resolve_accessors(when, doc, sequences, crs)?,
                        resolve_accessors(then, doc, sequences, crs)?,
                    ))
                })
                .collect::<Result<Vec<_>, LiteError>>()?,
            else_expr: resolve_boxed(else_expr.as_deref(), doc, sequences, crs)?,
        }),
        QExpr::Coalesce(items) => Ok(QExpr::Coalesce(resolve_list(items, doc, sequences, crs)?)),
        QExpr::NullIf(left, right) => Ok(QExpr::NullIf(
            Box::new(resolve_accessors(left, doc, sequences, crs)?),
            Box::new(resolve_accessors(right, doc, sequences, crs)?),
        )),
        QExpr::QuantifiedCompare {
            left,
            op,
            all,
            right,
        } => Ok(QExpr::QuantifiedCompare {
            left: Box::new(resolve_accessors(left, doc, sequences, crs)?),
            op: *op,
            all: *all,
            right: Box::new(resolve_accessors(right, doc, sequences, crs)?),
        }),
        QExpr::IsNull { expr, negated } => Ok(QExpr::IsNull {
            expr: Box::new(resolve_accessors(expr, doc, sequences, crs)?),
            negated: *negated,
        }),
        QExpr::Function { name, args } => {
            let args = resolve_list(args, doc, sequences, crs)?;
            let lowered = name.to_ascii_lowercase();
            match lowered.as_str() {
                "nextval" => {
                    let sequence = sequence_name(&lowered, &args, doc, crs)?;
                    Ok(QExpr::Literal(Value::Integer(
                        sequences.nextval(&sequence)?,
                    )))
                }
                "currval" => {
                    let sequence = sequence_name(&lowered, &args, doc, crs)?;
                    Ok(QExpr::Literal(Value::Integer(
                        sequences.currval(&sequence)?,
                    )))
                }
                "setval" => {
                    let (sequence, value) = setval_args(&args, doc, crs)?;
                    Ok(QExpr::Literal(Value::Integer(
                        sequences.setval(&sequence, value)?,
                    )))
                }
                _ => Ok(QExpr::Function {
                    name: name.clone(),
                    args,
                }),
            }
        }
    }
}

fn resolve_boxed(
    expr: Option<&QExpr>,
    doc: &Value,
    sequences: &LiteSequenceRegistry,
    crs: &CrsContext<'_>,
) -> Result<Option<Box<QExpr>>, LiteError> {
    expr.map(|e| resolve_accessors(e, doc, sequences, crs).map(Box::new))
        .transpose()
}

fn resolve_list(
    items: &[QExpr],
    doc: &Value,
    sequences: &LiteSequenceRegistry,
    crs: &CrsContext<'_>,
) -> Result<Vec<QExpr>, LiteError> {
    items
        .iter()
        .map(|item| resolve_accessors(item, doc, sequences, crs))
        .collect()
}

/// The single sequence-name argument of `nextval` / `currval`.
fn sequence_name(
    function: &str,
    args: &[QExpr],
    doc: &Value,
    crs: &CrsContext<'_>,
) -> Result<String, LiteError> {
    let [arg] = args else {
        return Err(LiteError::BadRequest {
            detail: format!(
                "{function}() takes exactly one argument, the sequence name; got {}",
                args.len()
            ),
        });
    };
    match arg.eval(doc, crs)? {
        Value::String(name) => Ok(name),
        other => Err(LiteError::BadRequest {
            detail: format!("{function}() sequence name must be text; got {other:?}"),
        }),
    }
}

/// The `(name, value)` arguments of `setval`.
fn setval_args(
    args: &[QExpr],
    doc: &Value,
    crs: &CrsContext<'_>,
) -> Result<(String, i64), LiteError> {
    let [name_arg, value_arg] = args else {
        return Err(LiteError::BadRequest {
            detail: format!(
                "setval() takes exactly two arguments, the sequence name and the value; got {}",
                args.len()
            ),
        });
    };
    let name = match name_arg.eval(doc, crs)? {
        Value::String(name) => name,
        other => {
            return Err(LiteError::BadRequest {
                detail: format!("setval() sequence name must be text; got {other:?}"),
            });
        }
    };
    let value = match value_arg.eval(doc, crs)? {
        Value::Integer(v) => v,
        other => {
            return Err(LiteError::BadRequest {
                detail: format!("setval() value must be an integer; got {other:?}"),
            });
        }
    };
    Ok((name, value))
}

#[cfg(test)]
#[path = "projection_tests.rs"]
mod tests;
