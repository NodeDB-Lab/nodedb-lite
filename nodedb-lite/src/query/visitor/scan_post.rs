// SPDX-License-Identifier: Apache-2.0

//! Post-processing for scan results: WHERE, ORDER BY, window functions,
//! projection, DISTINCT, OFFSET, LIMIT.

use std::collections::HashSet;

use nodedb_crs::CrsContext;
use nodedb_query::expr::types::SqlExpr as QExpr;
use nodedb_query::metadata_filter::matches_metadata_filter;
use nodedb_query::scan_filter::ScanFilter;
use nodedb_query::value_ops::compare_values;
use nodedb_sql::types::filter::Filter;
use nodedb_sql::types::query::{Projection, SortKey, WindowSpec};
use nodedb_types::result::QueryResult;
use nodedb_types::value::Value;

use super::scan_rows::value_to_json;

use crate::error::LiteError;
use crate::query::expr_convert::{convert_sql_expr, convert_sql_expr_qualified};
use crate::query::filter_convert::{LiteFilter, sql_filters_to_metadata};
use crate::query::statement_rows::RowShape;
use crate::query::visitor::window_post::apply_window_functions;
use crate::sequence::LiteSequenceRegistry;

/// Apply WHERE / ORDER BY / window functions / projection / DISTINCT /
/// OFFSET / LIMIT to a raw scan result.
///
/// Steps follow SQL semantics for a flat scan (no grouping or aggregation):
/// 1. WHERE filtering
/// 2. Window function evaluation
/// 3. ORDER BY sorting
/// 4. Target-list projection (computed and sequence expressions)
/// 5. DISTINCT deduplication over the projected shape
/// 6. OFFSET skip
/// 7. LIMIT take
///
/// This is Origin's order. The window pass runs before the sort so ORDER BY
/// can name a window alias; a window's own ORDER BY orders its partitions,
/// so the input order does not matter to it. Sorting runs before projection
/// so an ORDER BY key outside the SELECT list still resolves against the
/// scan columns. Projection reads each window output as a column and never
/// calls the window function.
pub(crate) fn apply_scan_post_processing_shaped(
    mut result: QueryResult,
    args: ScanPostArgs<'_>,
    shape: RowShape,
) -> Result<QueryResult, LiteError> {
    let ScanPostArgs {
        filters,
        sort_keys,
        window_specs,
        projection,
        sequences,
        limit,
        offset,
        distinct,
        crs,
    } = args;

    // Beside a star a listed window writes under a working key.
    let keyed = super::window_keys::key_windows_beside_a_star(window_specs, projection, sort_keys);
    let (window_specs, projection, sort_keys) = match &keyed {
        Some(clauses) => (
            clauses.specs.as_slice(),
            clauses.projection.as_slice(),
            clauses.sort_keys.as_slice(),
        ),
        None => (window_specs, projection, sort_keys),
    };

    // 1. WHERE — apply both primitive MetadataFilter and complex QExpr predicates.
    filter_rows_shaped(&mut result, filters, crs, shape)?;

    // 2. Window functions. A window reads each row's fields, so document
    // envelope rows open first.
    let shape = if !window_specs.is_empty() && shape != RowShape::Relational {
        result = crate::query::statement_rows::StatementResult { result, shape }.relational()?;
        RowShape::Relational
    } else {
        shape
    };
    apply_window_functions(&mut result, window_specs, crs)?;

    // 3. ORDER BY
    sort_rows_shaped(&mut result, sort_keys, crs, shape)?;

    // 4. Projection
    super::projection::project_scan_result_shaped(
        &mut result,
        projection,
        window_specs,
        sequences,
        crs,
        shape,
    )?;
    // A list other than a star emits relational rows.
    let shape = shape.projected(projection);

    // 5. DISTINCT — over the projected row.
    if distinct {
        distinct_rows_shaped(&mut result, &[], shape)?;
    }

    // 6. OFFSET
    if offset > 0 {
        result.rows = result.rows.into_iter().skip(offset).collect();
    }

    // 7. LIMIT
    if let Some(n) = limit {
        result.rows.truncate(n);
    }

    Ok(result)
}

/// Inputs of [`apply_scan_post_processing_shaped`].
pub(crate) struct ScanPostArgs<'a> {
    pub filters: &'a [Filter],
    pub sort_keys: &'a [SortKey],
    pub window_specs: &'a [WindowSpec],
    pub projection: &'a [Projection],
    pub sequences: &'a LiteSequenceRegistry,
    pub limit: Option<usize>,
    pub offset: usize,
    pub distinct: bool,
    /// Resolves the SRIDs of spatial expressions in every stage.
    pub crs: &'a CrsContext<'a>,
}

/// Retain only the rows satisfying `filters`, applying both the primitive
/// `MetadataFilter` form and the complex `QExpr` predicates. A no-op when
/// `filters` is empty or lowers to nothing.
pub(crate) fn filter_rows_shaped(
    result: &mut QueryResult,
    filters: &[Filter],
    crs: &CrsContext<'_>,
    shape: RowShape,
) -> Result<(), LiteError> {
    // Evaluation is fallible (a divide-by-zero predicate must fail the
    // statement, not drop the row), so the keep-decision is computed up front
    // rather than inside a `retain` closure that cannot propagate.
    let keep = filter_mask_shaped(result, filters, crs, shape)?;
    let mut iter = keep.into_iter();
    result.rows.retain(|_| iter.next().unwrap_or(true));
    Ok(())
}

/// Whether each row of `result` satisfies `filters`, in row order. Every
/// row passes when `filters` is empty or lowers to nothing.
pub(crate) fn filter_mask(
    result: &QueryResult,
    filters: &[Filter],
    crs: &CrsContext<'_>,
) -> Result<Vec<bool>, LiteError> {
    filter_mask_shaped(result, filters, crs, RowShape::Relational)
}

fn filter_mask_shaped(
    result: &QueryResult,
    filters: &[Filter],
    crs: &CrsContext<'_>,
    shape: RowShape,
) -> Result<Vec<bool>, LiteError> {
    if filters.is_empty() {
        return Ok(vec![true; result.rows.len()]);
    }
    if shape == RowShape::Relational && is_merged_rows(&result.columns) {
        return merged_row_mask(result, filters, crs);
    }
    let lf: LiteFilter = sql_filters_to_metadata(filters, &[])?;
    if lf.is_empty() {
        return Ok(vec![true; result.rows.len()]);
    }
    let columns = &result.columns;
    let mut keep = Vec::with_capacity(result.rows.len());
    for row in &result.rows {
        let json_doc = match shape {
            RowShape::NativeDocumentEnvelope => value_to_json(&shape.row_value(columns, row)?),
            RowShape::Relational => serde_json::Value::Object(
                columns
                    .iter()
                    .zip(row)
                    .map(|(name, value)| (name.clone(), value_to_json(value)))
                    .collect(),
            ),
        };
        let meta_pass = lf
            .meta
            .as_ref()
            .map(|f| matches_metadata_filter(&json_doc, f))
            .unwrap_or(true);
        if !meta_pass {
            keep.push(false);
            continue;
        }
        if lf.exprs.is_empty() {
            keep.push(true);
        } else {
            let typed_doc = shape.row_value(columns, row)?;
            keep.push(lf.eval_exprs(&typed_doc, crs)?);
        }
    }
    Ok(keep)
}

/// Whether `columns` are a join's merged-row keys, each `qualifier.column`.
/// A clause over merged rows names each field by its qualifier.
///
/// A tail over merged rows adds bare keys beside them, such as a window's
/// alias, so one qualified key marks the rows. A working key counts only
/// under a working qualifier. Only a join's working side, such as a scalar
/// subquery's value, keys a field that way. Its outer side can be group
/// rows or a constant row, whose keys are bare.
pub(super) fn is_merged_rows(columns: &[String]) -> bool {
    columns.iter().any(|column| {
        if super::working_keys::is_visible(column) {
            column.contains('.')
        } else {
            super::working_keys::is_working_side_key(column)
        }
    })
}

/// A qualified column reference reads the merged-row key it names.
pub(super) fn merged_key(key: &str) -> Result<String, LiteError> {
    Ok(key.to_string())
}

/// Whether each merged row of `result` satisfies `filters`, in row order.
fn merged_row_mask(
    result: &QueryResult,
    filters: &[Filter],
    crs: &CrsContext<'_>,
) -> Result<Vec<bool>, LiteError> {
    let compiled = super::join_predicate::compile(filters, &merged_key)?;
    result
        .rows
        .iter()
        .map(|row| {
            let document = Value::Object(
                result
                    .columns
                    .iter()
                    .cloned()
                    .zip(row.iter().cloned())
                    .collect(),
            );
            Ok(ScanFilter::all_match_value(&compiled, &document, crs)?)
        })
        .collect()
}

/// Deduplicate rows on the *would-be projected* shape, so SQL `DISTINCT`
/// semantics hold: two rows agreeing on every projected column are equal even
/// when their non-projected columns differ. An empty `projection` dedupes on
/// the whole row. A working key is no part of a row's identity.
///
/// Values compare by canonical value identity: `5`, `5.0` and a decimal
/// `5.00` are one value, and `1.5` and `1.50` are one value.
pub(crate) fn distinct_rows_shaped(
    result: &mut QueryResult,
    projection: &[String],
    shape: RowShape,
) -> Result<(), LiteError> {
    if shape == RowShape::Relational {
        let indices: Vec<_> = projection
            .iter()
            .map(|name| result.columns.iter().position(|column| column == name))
            .collect();
        let identity = super::working_keys::identity_positions(&result.columns);
        let mut seen = HashSet::new();
        let mut keep = Vec::with_capacity(result.rows.len());
        for row in &result.rows {
            let values: Vec<Value> = if projection.is_empty() {
                identity
                    .iter()
                    .map(|index| row.get(*index).cloned().unwrap_or(Value::Null))
                    .collect()
            } else {
                indices
                    .iter()
                    .map(|index| {
                        index
                            .and_then(|index| row.get(index))
                            .cloned()
                            .unwrap_or(Value::Null)
                    })
                    .collect()
            };
            keep.push(seen.insert(crate::query::value_identity::values_identity(&values)?));
        }
        let mut keep = keep.into_iter();
        result.rows.retain(|_| keep.next().unwrap_or(false));
        return Ok(());
    }
    let columns = &result.columns;
    let mut seen = HashSet::new();
    let mut keep = Vec::with_capacity(result.rows.len());
    for row in &result.rows {
        let mut value = shape.row_value(columns, row)?;
        if let Value::Object(fields) = &mut value {
            fields.retain(|name, _| {
                super::working_keys::is_visible(name)
                    && (projection.is_empty() || projection.contains(name))
            });
        }
        keep.push(seen.insert(crate::query::value_identity::values_identity(
            std::slice::from_ref(&value),
        )?));
    }
    let mut keep = keep.into_iter();
    result.rows.retain(|_| keep.next().unwrap_or(false));
    Ok(())
}

/// Sort rows by `sort_keys` in place. A no-op when `sort_keys` is empty.
pub(crate) fn sort_rows(
    result: &mut QueryResult,
    sort_keys: &[SortKey],
    crs: &CrsContext<'_>,
) -> Result<(), LiteError> {
    sort_rows_shaped(result, sort_keys, crs, RowShape::Relational)
}

pub(crate) fn sort_rows_shaped(
    result: &mut QueryResult,
    sort_keys: &[SortKey],
    crs: &CrsContext<'_>,
    shape: RowShape,
) -> Result<(), LiteError> {
    if sort_keys.is_empty() {
        return Ok(());
    }
    // Envelope headers describe storage slots. Sort expressions read public payload fields.
    let resolved = resolve_sort_keys(sort_keys, &result.columns, shape)?;
    // Decorate-sort-undecorate: an expression sort key is fallible, and a
    // comparator cannot propagate, so every key is materialized once before
    // the sort — which also avoids re-evaluating it on each comparison.
    let mut decorated: Vec<(Vec<Value>, Vec<Value>)> = Vec::with_capacity(result.rows.len());
    for row in std::mem::take(&mut result.rows) {
        let mut document = None;
        let keys = resolved
            .iter()
            .map(|sk| extract_key_value(&row, &result.columns, &sk.key, crs, shape, &mut document))
            .collect::<Result<Vec<_>, LiteError>>()?;
        decorated.push((keys, row));
    }
    decorated.sort_by(|a, b| compare_keys(&a.0, &b.0, &resolved));
    result.rows = decorated.into_iter().map(|(_, row)| row).collect();
    Ok(())
}

/// Per-sort-key descriptor resolved to either a column index or a query-side expression.
enum ResolvedKey {
    ColIndex(usize),
    Expr(QExpr),
}

struct SortKeyResolved {
    key: ResolvedKey,
    ascending: bool,
    nulls_first: bool,
}

fn resolve_sort_keys(
    sort_keys: &[SortKey],
    columns: &[String],
    shape: RowShape,
) -> Result<Vec<SortKeyResolved>, LiteError> {
    let merged = shape == RowShape::Relational && is_merged_rows(columns);
    sort_keys
        .iter()
        .map(|sk| {
            let key = match &sk.expr {
                nodedb_sql::types_expr::SqlExpr::Column { table, name }
                    if shape == RowShape::Relational =>
                {
                    // A join's merged rows key each field `qualifier.column`.
                    // Any other output column is a bare name, so a qualified
                    // reference (`t.col`) matches it once the qualifier is
                    // stripped. A bare key over a WHERE subquery's join
                    // names the one merged field of its name.
                    let qualified = table.as_ref().map(|table| format!("{table}.{name}"));
                    let bare = name.rsplit('.').next().unwrap_or(name);
                    let idx = qualified
                        .and_then(|key| columns.iter().position(|c| *c == key))
                        .or_else(|| columns.iter().position(|c| c == name))
                        .or_else(|| columns.iter().position(|c| c == bare))
                        .or_else(|| only_merged_field(columns, bare))
                        .ok_or_else(|| LiteError::BadRequest {
                            detail: format!("ORDER BY column '{name}' not found in scan output"),
                        })?;
                    ResolvedKey::ColIndex(idx)
                }
                other if merged => {
                    ResolvedKey::Expr(convert_sql_expr_qualified(other, &merged_key)?)
                }
                other => ResolvedKey::Expr(convert_sql_expr(other)?),
            };
            Ok(SortKeyResolved {
                key,
                ascending: sk.ascending,
                nulls_first: sk.nulls_first,
            })
        })
        .collect()
}

/// The position of the one merged-row key `<qualifier>.<name>` in
/// `columns`. `None` when no key or several keys end in `name`.
fn only_merged_field(columns: &[String], name: &str) -> Option<usize> {
    let mut found = columns.iter().enumerate().filter(|(_, column)| {
        column
            .rsplit_once('.')
            .is_some_and(|(_, field)| field == name)
    });
    match (found.next(), found.next()) {
        (Some((index, _)), None) => Some(index),
        _ => None,
    }
}

/// Compare two rows' pre-materialized sort-key values, honouring each key's
/// direction and NULL placement.
fn compare_keys(a: &[Value], b: &[Value], keys: &[SortKeyResolved]) -> std::cmp::Ordering {
    for (i, sk) in keys.iter().enumerate() {
        let va = a.get(i).unwrap_or(&Value::Null);
        let vb = b.get(i).unwrap_or(&Value::Null);
        let ord = cmp_with_nulls(va, vb, sk.nulls_first);
        let ord = if sk.ascending { ord } else { ord.reverse() };
        if ord != std::cmp::Ordering::Equal {
            return ord;
        }
    }
    std::cmp::Ordering::Equal
}

fn extract_key_value(
    row: &[Value],
    columns: &[String],
    key: &ResolvedKey,
    crs: &CrsContext<'_>,
    shape: RowShape,
    document: &mut Option<Value>,
) -> Result<Value, LiteError> {
    match key {
        ResolvedKey::ColIndex(idx) => Ok(row.get(*idx).cloned().unwrap_or(Value::Null)),
        ResolvedKey::Expr(expr) => {
            let doc = match document {
                Some(doc) => doc,
                None => document.insert(shape.row_value(columns, row)?),
            };
            Ok(expr.eval(doc, crs)?)
        }
    }
}

fn cmp_with_nulls(a: &Value, b: &Value, nulls_first: bool) -> std::cmp::Ordering {
    match (a, b) {
        (Value::Null, Value::Null) => std::cmp::Ordering::Equal,
        (Value::Null, _) => {
            if nulls_first {
                std::cmp::Ordering::Less
            } else {
                std::cmp::Ordering::Greater
            }
        }
        (_, Value::Null) => {
            if nulls_first {
                std::cmp::Ordering::Greater
            } else {
                std::cmp::Ordering::Less
            }
        }
        (va, vb) => compare_values(va, vb),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use nodedb_sql::types_expr::SqlExpr;

    fn ascending(field: &str) -> SortKey {
        SortKey {
            expr: SqlExpr::Column {
                table: None,
                name: field.into(),
            },
            ascending: true,
            nulls_first: false,
        }
    }

    #[test]
    fn envelope_sort_reads_public_fields_and_preserves_storage_rows() {
        let shape = RowShape::NativeDocumentEnvelope;
        let payload = |rank: i64| {
            let fields = std::collections::HashMap::from([
                ("rank".into(), Value::Integer(rank)),
                ("document".into(), Value::String(format!("literal {rank}"))),
            ]);
            Value::Bytes(
                crate::nodedb::convert::encode_document_fields(&fields).expect("native payload"),
            )
        };
        let original = vec![
            vec![Value::String("a".into()), payload(2)],
            vec![Value::String("b".into()), payload(1)],
        ];
        let mut result = QueryResult {
            columns: vec!["id".into(), "data".into()],
            rows: original.clone(),
            rows_affected: 0,
            command: None,
        };
        for field in ["rank", "document"] {
            result.rows = original.clone();
            sort_rows_shaped(
                &mut result,
                &[ascending(field)],
                &CrsContext::builtin_only(),
                shape,
            )
            .expect("public payload sort");
            assert_eq!(result.columns, ["id", "data"]);
            assert_eq!(result.rows, [original[1].clone(), original[0].clone()]);
        }
    }

    #[test]
    fn distinct_skips_working_keys_and_merged_rows_ignore_them() {
        let rank = "\0\0distinct_on_row";
        let mut result = QueryResult {
            columns: vec!["v".into(), rank.into()],
            rows: vec![
                vec![Value::Integer(5), Value::Integer(1)],
                vec![Value::Integer(5), Value::Integer(2)],
                vec![Value::Integer(6), Value::Integer(3)],
            ],
            rows_affected: 0,
            command: None,
        };
        distinct_rows_shaped(&mut result, &[], RowShape::Relational).expect("distinct");
        assert_eq!(result.rows.len(), 2);
        assert!(is_merged_rows(&["u.id".into(), rank.into()]));
        assert!(is_merged_rows(&["u.id".into(), "rn".into()]));
        assert!(!is_merged_rows(&[rank.into()]));
        assert!(!is_merged_rows(&["id".into(), "rn".into()]));
        assert!(!is_merged_rows(&["id".into(), format!("t.{rank}")]));
    }

    /// Group rows or a constant row joined to a scalar subquery's side key
    /// the outer fields bare. The side's working qualifier marks them merged.
    #[test]
    fn a_scalar_sides_working_qualifier_marks_merged_rows() {
        let value = "\0\0scalar_0_00ff.\0\0scalar_value".to_string();
        assert!(is_merged_rows(&["cust_id".into(), value.clone()]));
        assert!(is_merged_rows(std::slice::from_ref(&value)));
    }

    #[test]
    fn relational_sort_keeps_document_and_data_values_literal() {
        let original = vec![
            vec![
                Value::String(r#"{"hidden":2}"#.into()),
                Value::Bytes(vec![2, 2]),
            ],
            vec![
                Value::String(r#"{"hidden":1}"#.into()),
                Value::Bytes(vec![1]),
            ],
        ];
        for field in ["document", "data"] {
            let mut result = QueryResult {
                columns: vec!["document".into(), "data".into()],
                rows: original.clone(),
                rows_affected: 0,
                command: None,
            };
            sort_rows_shaped(
                &mut result,
                &[ascending(field)],
                &CrsContext::builtin_only(),
                RowShape::Relational,
            )
            .expect("literal column sort");
            assert_eq!(result.rows, [original[1].clone(), original[0].clone()]);
        }
    }
}
