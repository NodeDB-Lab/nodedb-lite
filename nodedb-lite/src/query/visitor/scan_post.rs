// SPDX-License-Identifier: Apache-2.0

//! Post-processing for scan results: WHERE, ORDER BY, window functions,
//! projection, DISTINCT, OFFSET, LIMIT.

use std::collections::HashSet;

use nodedb_crs::CrsContext;
use nodedb_query::expr::types::SqlExpr as QExpr;
use nodedb_query::metadata_filter::matches_metadata_filter;
use nodedb_query::value_ops::compare_values;
use nodedb_sql::types::filter::Filter;
use nodedb_sql::types::query::{Projection, SortKey, WindowSpec};
use nodedb_types::result::QueryResult;
use nodedb_types::value::Value;

pub(in crate::query) use super::scan_rows::row_to_typed_value;
use super::scan_rows::{row_to_json, value_to_json};

use crate::error::LiteError;
use crate::query::expr_convert::convert_sql_expr;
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

    // 1. WHERE — apply both primitive MetadataFilter and complex QExpr predicates.
    filter_rows_shaped(&mut result, filters, crs, shape)?;

    // 2. Window functions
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

    // 5. DISTINCT — over the projected row.
    if distinct {
        distinct_rows_shaped(&mut result, &[], shape);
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
    filter_mask_shaped(result, filters, crs, RowShape::DocumentEnvelope)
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
    let lf: LiteFilter = sql_filters_to_metadata(filters, &[])?;
    if lf.is_empty() {
        return Ok(vec![true; result.rows.len()]);
    }
    let columns = &result.columns;
    let mut keep = Vec::with_capacity(result.rows.len());
    for row in &result.rows {
        let json_doc = match shape {
            RowShape::DocumentEnvelope => row_to_json(columns, row),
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

/// Deduplicate rows on the *would-be projected* shape, so SQL `DISTINCT`
/// semantics hold: two rows agreeing on every projected column are equal even
/// when their non-projected columns differ. An empty `projection` dedupes on
/// the whole row.
pub(crate) fn distinct_rows_shaped(
    result: &mut QueryResult,
    projection: &[String],
    shape: RowShape,
) {
    if shape == RowShape::Relational {
        let indices: Vec<_> = projection
            .iter()
            .map(|name| result.columns.iter().position(|column| column == name))
            .collect();
        let mut seen = HashSet::new();
        result.rows.retain(|row| {
            let values = if projection.is_empty() {
                row.iter().map(value_to_json).collect()
            } else {
                indices
                    .iter()
                    .map(|index| {
                        index
                            .and_then(|index| row.get(index))
                            .map(value_to_json)
                            .unwrap_or(serde_json::Value::Null)
                    })
                    .collect::<Vec<_>>()
            };
            seen.insert(serde_json::Value::Array(values).to_string())
        });
        return;
    }
    let columns = result.columns.clone();
    let mut seen: HashSet<String> = HashSet::new();
    result.rows.retain(|row| {
        let doc = if projection.is_empty() {
            row_to_json(&columns, row)
        } else {
            project_row(&columns, row, projection)
        };
        seen.insert(serde_json::to_string(&doc).unwrap_or_default())
    });
}

/// Sort rows by `sort_keys` in place. A no-op when `sort_keys` is empty.
pub(crate) fn sort_rows(
    result: &mut QueryResult,
    sort_keys: &[SortKey],
    crs: &CrsContext<'_>,
) -> Result<(), LiteError> {
    sort_rows_shaped(result, sort_keys, crs, RowShape::DocumentEnvelope)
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

/// A row reduced to the named columns, as JSON — the DISTINCT key for a
/// projected target list.
fn project_row(columns: &[String], row: &[Value], projection: &[String]) -> serde_json::Value {
    let mut map = serde_json::Map::new();
    for name in projection {
        let value = columns
            .iter()
            .position(|c| c == name)
            .and_then(|i| row.get(i))
            .map_or(serde_json::Value::Null, value_to_json);
        map.insert(name.clone(), value);
    }
    serde_json::Value::Object(map)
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
    sort_keys
        .iter()
        .map(|sk| {
            let key = match &sk.expr {
                nodedb_sql::types_expr::SqlExpr::Column { name, .. }
                    if shape == RowShape::Relational =>
                {
                    // Output columns are bare names, so a qualified reference
                    // (`t.col`) only matches once the qualifier is stripped.
                    let bare = name.rsplit('.').next().unwrap_or(name);
                    let idx = columns
                        .iter()
                        .position(|c| c == name)
                        .or_else(|| columns.iter().position(|c| c == bare))
                        .ok_or_else(|| LiteError::BadRequest {
                            detail: format!("ORDER BY column '{name}' not found in scan output"),
                        })?;
                    ResolvedKey::ColIndex(idx)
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
        for shape in [RowShape::DocumentEnvelope, RowShape::NativeDocumentEnvelope] {
            let payload = |rank: i64| {
                let value = Value::Object(std::collections::HashMap::from([
                    ("rank".into(), Value::Integer(rank)),
                    ("document".into(), Value::String(format!("literal {rank}"))),
                ]));
                if shape == RowShape::DocumentEnvelope {
                    Value::String(format!(r#"{{"rank":{rank},"document":"literal {rank}"}}"#))
                } else {
                    Value::Bytes(zerompk::to_msgpack_vec(&value).expect("native payload"))
                }
            };
            let original = vec![
                vec![Value::String("a".into()), payload(2)],
                vec![Value::String("b".into()), payload(1)],
            ];
            let mut result = QueryResult {
                columns: vec!["id".into(), "document".into()],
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
                assert_eq!(result.columns, ["id", "document"]);
                assert_eq!(result.rows, [original[1].clone(), original[0].clone()]);
            }
        }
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
