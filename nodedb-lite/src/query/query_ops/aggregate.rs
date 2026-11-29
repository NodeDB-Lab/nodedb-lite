// SPDX-License-Identifier: Apache-2.0
//! Aggregate and PartialAggregate QueryOp implementations for Lite.
//!
//! Supports GROUP BY, aggregate functions (COUNT, SUM, AVG, MIN, MAX,
//! TS_STDDEV, and the DISTINCT forms of COUNT, SUM and AVG), HAVING,
//! ORDER BY, and GROUPING SETS (ROLLUP/CUBE) expansion. Any other function
//! is refused.

use std::collections::HashMap;

use nodedb_crs::CrsContext;
use nodedb_physical::physical_plan::query::AggregateSpec;
use nodedb_physical::physical_plan::{PARAMETERIZED_AGGREGATE_FUNCTIONS, SortKeySpec};
use nodedb_query::EvalError;
use nodedb_query::expr::GroupKeySpec;
use nodedb_query::scan_filter::ScanFilter;
use nodedb_sql::planner::agg_naming::group_key_final_names;
use nodedb_types::result::QueryResult;
use nodedb_types::value::Value;

use crate::error::LiteError;

use super::aggregate_group::{GroupMap, group_rows, read_field};
use super::aggregate_numeric::Numeric;

// ─── Public entry points ─────────────────────────────────────────────────────

/// The plan parts of a full Aggregate. `filters` and `having` are encoded
/// `ScanFilter` lists. An empty `grouping_sets` means one plain GROUP BY.
#[derive(Clone, Copy)]
pub struct AggregatePlan<'p> {
    pub group_by: &'p [GroupKeySpec],
    pub aggregates: &'p [AggregateSpec],
    pub filters: &'p [u8],
    pub having: &'p [u8],
    pub sort_keys: &'p [SortKeySpec],
    pub grouping_sets: &'p [Vec<u32>],
}

/// Execute a full Aggregate: apply filters, group, aggregate, HAVING, sort.
pub fn execute_aggregate(
    rows: Vec<HashMap<String, Value>>,
    plan: AggregatePlan<'_>,
    crs: &CrsContext<'_>,
) -> Result<QueryResult, LiteError> {
    let AggregatePlan {
        group_by,
        aggregates,
        filters,
        having,
        sort_keys,
        grouping_sets,
    } = plan;
    let scan_filters = decode_filters(filters)?;
    let having_filters = decode_filters(having)?;

    let filtered = retain_matching(rows, &scan_filters, crs)?;

    if grouping_sets.is_empty() {
        // Plain GROUP BY — single grouping set containing all group_by columns.
        let grouped = group_rows(&filtered, group_by, crs)?;
        let mut result_rows = compute_aggregate_groups(grouped, group_by, aggregates, crs)?;
        apply_having(&mut result_rows, &having_filters, group_by, aggregates, crs)?;
        apply_sort(&mut result_rows, sort_keys, group_by, aggregates, crs)?;
        let columns = make_columns(group_by, aggregates);
        Ok(QueryResult {
            columns,
            rows: result_rows,
            rows_affected: 0,
            command: None,
        })
    } else {
        // GROUPING SETS: union results for each subset.
        let mut all_rows: Vec<Vec<Value>> = Vec::new();
        for set_indices in grouping_sets {
            let subset: Vec<GroupKeySpec> = set_indices
                .iter()
                .filter_map(|&i| group_by.get(i as usize).cloned())
                .collect();
            let grouped = group_rows(&filtered, &subset, crs)?;
            let mut set_rows = compute_aggregate_groups(grouped, &subset, aggregates, crs)?;
            // Null-fill absent group columns.
            let full_col_count = group_by.len();
            for row in &mut set_rows {
                while row.len() < full_col_count + aggregates.len() {
                    row.insert(set_indices.len(), Value::Null);
                }
            }
            apply_having(&mut set_rows, &having_filters, &subset, aggregates, crs)?;
            all_rows.extend(set_rows);
        }
        apply_sort(&mut all_rows, sort_keys, group_by, aggregates, crs)?;
        let columns = make_columns(group_by, aggregates);
        Ok(QueryResult {
            columns,
            rows: all_rows,
            rows_affected: 0,
            command: None,
        })
    }
}

/// Execute a PartialAggregate.
///
/// On single-node Lite, data is already local so this produces the same
/// final result as Aggregate (no HAVING/sort/grouping_sets) and encodes it
/// in the partial-state format Origin expects: each output row is
/// `[group_key_col_0, ..., group_key_col_N, count_i64, sum_f64, min, max, ...]`
/// in the same column order as `make_columns`, with a leading `__partial`
/// boolean column set to `true` so the Control-Plane merger can distinguish
/// partial from final results.
pub fn execute_partial_aggregate(
    rows: Vec<HashMap<String, Value>>,
    group_by: &[String],
    aggregates: &[AggregateSpec],
    filters: &[u8],
    crs: &CrsContext<'_>,
) -> Result<QueryResult, LiteError> {
    // `QueryOp::PartialAggregate` groups by bare column names only, so the
    // column → spec lift is lossless here.
    let group_by: Vec<GroupKeySpec> = group_by.iter().map(GroupKeySpec::column).collect();
    let group_by = group_by.as_slice();
    let scan_filters = decode_filters(filters)?;
    let filtered = retain_matching(rows, &scan_filters, crs)?;

    let grouped = group_rows(&filtered, group_by, crs)?;
    let result_rows = compute_aggregate_groups(grouped, group_by, aggregates, crs)?;

    let mut columns = vec!["__partial".to_string()];
    columns.extend(make_columns(group_by, aggregates));

    let output = result_rows
        .into_iter()
        .map(|mut row| {
            row.insert(0, Value::Bool(true));
            row
        })
        .collect();

    Ok(QueryResult {
        columns,
        rows: output,
        rows_affected: 0,
        command: None,
    })
}

// ─── Internal helpers ─────────────────────────────────────────────────────────

fn decode_filters(bytes: &[u8]) -> Result<Vec<ScanFilter>, LiteError> {
    if bytes.is_empty() {
        return Ok(Vec::new());
    }
    zerompk::from_msgpack(bytes).map_err(|e| LiteError::Serialization {
        detail: format!("decode filters: {e}"),
    })
}

/// Keep only the rows matching every filter. Evaluation is fallible (a
/// divide-by-zero predicate fails the statement rather than dropping the row),
/// so this replaces the `filter(..).collect()` form it grew out of.
fn retain_matching(
    rows: Vec<HashMap<String, Value>>,
    filters: &[ScanFilter],
    crs: &CrsContext<'_>,
) -> Result<Vec<HashMap<String, Value>>, LiteError> {
    if filters.is_empty() {
        return Ok(rows);
    }
    let mut kept = Vec::with_capacity(rows.len());
    for row in rows {
        let doc = Value::Object(row.clone());
        if ScanFilter::all_match_value(filters, &doc, crs)? {
            kept.push(row);
        }
    }
    Ok(kept)
}

fn compute_aggregate_groups(
    groups: GroupMap,
    _group_by: &[GroupKeySpec],
    aggregates: &[AggregateSpec],
    crs: &CrsContext<'_>,
) -> Result<Vec<Vec<Value>>, LiteError> {
    let mut result = Vec::with_capacity(groups.len());
    for (_key_str, (key_vals, group_rows)) in groups {
        let mut row: Vec<Value> = key_vals;
        for spec in aggregates {
            let agg_val = compute_one_aggregate(&group_rows, spec, crs)?;
            row.push(agg_val);
        }
        result.push(row);
    }
    Ok(result)
}

fn compute_one_aggregate(
    group: &[HashMap<String, Value>],
    spec: &AggregateSpec,
    crs: &CrsContext<'_>,
) -> Result<Value, LiteError> {
    let func = spec.function.to_uppercase();
    // Lite has no accumulator for a parameterized aggregate (`approx_topk`,
    // `approx_percentile`, `percentile_cont`), so its parameter has nothing
    // to feed.
    if spec.param.is_some()
        || PARAMETERIZED_AGGREGATE_FUNCTIONS.contains(&spec.function.to_lowercase().as_str())
    {
        return Err(unsupported_function(&spec.function));
    }
    if func == "COUNT" && spec.field == "*" && spec.expr.is_none() {
        return Ok(Value::Integer(group.len() as i64));
    }
    // One input per row: the evaluated argument expression, or the field.
    // A NULL input is skipped by every function below.
    let inputs: Vec<Value> = group
        .iter()
        .map(|row| match &spec.expr {
            Some(expr) => Ok(expr.eval(&Value::Object(row.clone()), crs)?),
            None => Ok(read_field(row, &spec.field)),
        })
        .collect::<Result<_, LiteError>>()?;
    let non_null = || inputs.iter().filter(|v| !matches!(v, Value::Null));
    let distinct = || {
        let mut seen: Vec<&Value> = Vec::new();
        for v in non_null() {
            if !seen.contains(&v) {
                seen.push(v);
            }
        }
        seen
    };
    match func.as_str() {
        "COUNT" => Ok(Value::Integer(non_null().count() as i64)),
        "COUNT_DISTINCT" => Ok(Value::Integer(distinct().len() as i64)),
        "SUM" => Numeric::collect(non_null())
            .sum()
            .map_err(|e| total_error(spec, e)),
        "SUM_DISTINCT" => Numeric::collect(distinct().into_iter())
            .sum()
            .map_err(|e| total_error(spec, e)),
        "AVG" => Numeric::collect(non_null())
            .avg()
            .map_err(|e| total_error(spec, e)),
        "AVG_DISTINCT" => Numeric::collect(distinct().into_iter())
            .avg()
            .map_err(|e| total_error(spec, e)),
        "TS_STDDEV" => {
            // Population standard deviation; NULL below two inputs.
            let mut accum = nodedb_query::ts_functions::TsStddevAccum::new();
            for v in Numeric::collect(non_null()).as_f64() {
                accum.update(v);
            }
            Ok(accum
                .evaluate_population()
                .map_or(Value::Null, Value::Float))
        }
        "MIN" => {
            let numeric = Numeric::collect(non_null());
            if !numeric.is_empty() {
                Ok(numeric.min())
            } else {
                // String MIN
                let s = non_null()
                    .filter_map(|v| v.as_str().map(|s| s.to_string()))
                    .min();
                Ok(s.map(Value::String).unwrap_or(Value::Null))
            }
        }
        "MAX" => {
            let numeric = Numeric::collect(non_null());
            if !numeric.is_empty() {
                Ok(numeric.max())
            } else {
                let s = non_null()
                    .filter_map(|v| v.as_str().map(|s| s.to_string()))
                    .max();
                Ok(s.map(Value::String).unwrap_or(Value::Null))
            }
        }
        _ => Err(unsupported_function(&spec.function)),
    }
}

/// The error of a SUM or AVG total. An exact total past the `Decimal` range
/// is `NumericValueOutOfRange`, SQLSTATE `22003` as on Origin, and names the
/// aggregate and its column.
fn total_error(spec: &AggregateSpec, e: EvalError) -> LiteError {
    match e {
        EvalError::NumericOverflow { .. } => LiteError::NumericValueOutOfRange {
            detail: format!(
                "{}({}): integer total out of range",
                spec.function.to_lowercase(),
                spec.field
            ),
        },
        other @ (EvalError::DivisionByZero
        | EvalError::UnknownFunction { .. }
        | EvalError::VectorDimensionMismatch { .. }
        | EvalError::ArgumentType { .. }
        | EvalError::InvalidJsonPath { .. }
        | EvalError::Crs { .. }
        | EvalError::MixedSrid { .. }
        | EvalError::Transform { .. }
        | EvalError::Geometry { .. }
        | EvalError::ArgumentValue { .. }
        | EvalError::InvalidTextRepresentation { .. }
        | EvalError::InvalidDatetimeFormat { .. }
        | EvalError::NumericFieldOverflow { .. }
        | EvalError::OutOfRange(_)
        | EvalError::NumericSpecialValue { .. }
        | EvalError::MathDomain(_)) => LiteError::from(other),
    }
}

fn unsupported_function(function: &str) -> LiteError {
    LiteError::Unsupported {
        detail: format!("aggregate function {function}() is not supported in Lite"),
    }
}

fn apply_having(
    rows: &mut Vec<Vec<Value>>,
    having: &[ScanFilter],
    group_by: &[GroupKeySpec],
    aggregates: &[AggregateSpec],
    crs: &CrsContext<'_>,
) -> Result<(), LiteError> {
    if having.is_empty() {
        return Ok(());
    }
    let columns = make_columns(group_by, aggregates);
    // HAVING evaluation is fallible, so the keep-decision is computed before
    // the retain rather than inside a closure that cannot propagate.
    let mut keep = Vec::with_capacity(rows.len());
    for row in rows.iter() {
        let mut map = HashMap::new();
        for (col, val) in columns.iter().zip(row.iter()) {
            map.insert(col.clone(), val.clone());
        }
        let doc = Value::Object(map);
        keep.push(ScanFilter::all_match_value(having, &doc, crs)?);
    }
    let mut iter = keep.into_iter();
    rows.retain(|_| iter.next().unwrap_or(true));
    Ok(())
}

/// Sort the aggregated `rows` by `sort_keys`.
///
/// A column key reads the output column of that name. Any other key
/// evaluates its expression over the output row, keyed by column name.
fn apply_sort(
    rows: &mut Vec<Vec<Value>>,
    sort_keys: &[SortKeySpec],
    group_by: &[GroupKeySpec],
    aggregates: &[AggregateSpec],
    crs: &CrsContext<'_>,
) -> Result<(), LiteError> {
    if sort_keys.is_empty() {
        return Ok(());
    }
    let columns = make_columns(group_by, aggregates);
    // An expression key is fallible and a comparator cannot propagate, so
    // every key is evaluated once before the sort.
    let mut decorated = Vec::with_capacity(rows.len());
    for row in std::mem::take(rows) {
        let mut document = None;
        let mut keys = Vec::with_capacity(sort_keys.len());
        for key in sort_keys {
            let value = match key.as_column() {
                Some(col) => columns
                    .iter()
                    .position(|c| c == col)
                    .and_then(|i| row.get(i))
                    .cloned()
                    .unwrap_or(Value::Null),
                None => {
                    let document = document.get_or_insert_with(|| {
                        Value::Object(columns.iter().cloned().zip(row.iter().cloned()).collect())
                    });
                    key.expr.eval(document, crs)?
                }
            };
            keys.push(value);
        }
        decorated.push((keys, row));
    }
    decorated.sort_by(|(a, _), (b, _)| {
        for (key, (av, bv)) in sort_keys.iter().zip(a.iter().zip(b)) {
            // NULL placement is absolute; the direction never flips it.
            let ord = match key.order_nulls(av == &Value::Null, bv == &Value::Null) {
                Some(ord) => ord,
                None => key.direct(crate::query::value_utils::compare_nulls_first(av, bv)),
            };
            if ord != std::cmp::Ordering::Equal {
                return ord;
            }
        }
        std::cmp::Ordering::Equal
    });
    rows.extend(decorated.into_iter().map(|(_, row)| row));
    Ok(())
}

/// Rename each group key column to its SELECT-list alias.
///
/// The first `key_count` result columns are the group keys, and the rest
/// are the aggregates. `aliases` runs parallel to the group keys. The
/// planner's `group_key_final_names` picks each key's final name. A `None`
/// entry, a missing one, or an alias another column of the row holds keeps
/// the key's row name.
pub(crate) fn apply_group_key_aliases(
    result: &mut QueryResult,
    key_count: usize,
    aliases: &[Option<String>],
) {
    if aliases.iter().all(Option::is_none) {
        return;
    }
    let (keys, aggregates) = result.columns.split_at(key_count.min(result.columns.len()));
    let aggregate_names: Vec<&str> = aggregates.iter().map(String::as_str).collect();
    let final_names = group_key_final_names(keys, aliases, &aggregate_names);
    for (column, name) in result.columns.iter_mut().zip(final_names) {
        *column = name;
    }
}

pub(crate) fn make_columns(group_by: &[GroupKeySpec], aggregates: &[AggregateSpec]) -> Vec<String> {
    let mut cols: Vec<String> = group_by.iter().map(|s| s.output_name.clone()).collect();
    for spec in aggregates {
        if let Some(alias) = &spec.user_alias {
            cols.push(alias.clone());
        } else {
            cols.push(spec.alias.clone());
        }
    }
    cols
}

// ─── Tests ────────────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::*;
    use nodedb_physical::physical_plan::query::AggregateSpec;
    use nodedb_query::expr::{BinaryOp, SqlExpr};

    /// A plan with no filters, HAVING, sort or grouping sets.
    fn plain_plan<'p>(
        group_by: &'p [GroupKeySpec],
        aggregates: &'p [AggregateSpec],
    ) -> AggregatePlan<'p> {
        AggregatePlan {
            group_by,
            aggregates,
            filters: &[],
            having: &[],
            sort_keys: &[],
            grouping_sets: &[],
        }
    }

    fn make_spec(function: &str, field: &str, alias: &str) -> AggregateSpec {
        AggregateSpec {
            function: function.to_string(),
            alias: alias.to_string(),
            user_alias: None,
            field: field.to_string(),
            expr: None,
            param: None,
        }
    }

    fn make_rows(data: &[(&str, i64, f64)]) -> Vec<HashMap<String, Value>> {
        data.iter()
            .map(|(cat, n, price)| {
                let mut m = HashMap::new();
                m.insert("category".into(), Value::String(cat.to_string()));
                m.insert("count".into(), Value::Integer(*n));
                m.insert("price".into(), Value::Float(*price));
                m
            })
            .collect()
    }

    #[test]
    fn group_by_with_having() {
        let rows = make_rows(&[("a", 1, 10.0), ("a", 2, 20.0), ("b", 3, 5.0)]);
        let aggregates = vec![
            make_spec("COUNT", "*", "cnt"),
            make_spec("SUM", "price", "total"),
        ];
        // HAVING total > 10
        let having_filter = ScanFilter {
            field: "total".into(),
            op: nodedb_query::scan_filter::FilterOp::Gt,
            value: Value::Float(10.0),
            clauses: Vec::new(),
            expr: None,
        };
        let having_bytes = zerompk::to_msgpack_vec(&vec![having_filter]).unwrap();

        let result = execute_aggregate(
            rows,
            AggregatePlan {
                group_by: &[GroupKeySpec::column("category")],
                aggregates: &aggregates,
                filters: &[],
                having: &having_bytes,
                sort_keys: &[],
                grouping_sets: &[],
            },
            &CrsContext::builtin_only(),
        )
        .unwrap();
        // Only group "a" has total=30 > 10; group "b" has total=5.0
        assert_eq!(result.rows.len(), 1);
        let cat = &result.rows[0][0];
        assert_eq!(cat, &Value::String("a".into()));
    }

    #[test]
    fn integer_sum_past_i64_does_not_clamp() {
        let rows = make_rows(&[("a", i64::MAX, 1.0), ("a", 1, 1.0)]);
        let aggregates = vec![make_spec("SUM", "count", "total")];
        let result = execute_aggregate(
            rows,
            plain_plan(&[], &aggregates),
            &CrsContext::builtin_only(),
        )
        .unwrap();
        assert_eq!(
            result.rows[0][0],
            Value::Decimal(rust_decimal::Decimal::from_i128_with_scale(
                i128::from(i64::MAX) + 1,
                0
            ))
        );
    }

    #[test]
    fn integer_sum_overflow_names_aggregate_and_column() {
        let row = |amount| {
            let mut m = HashMap::new();
            m.insert("amount".to_string(), Value::Decimal(amount));
            m
        };
        let max = rust_decimal::Decimal::MAX;
        let aggregates = vec![make_spec("SUM", "amount", "total")];
        let err = execute_aggregate(
            vec![row(max), row(max)],
            plain_plan(&[], &aggregates),
            &CrsContext::builtin_only(),
        )
        .unwrap_err();
        match err {
            LiteError::NumericValueOutOfRange { detail } => {
                assert!(detail.contains("sum(amount)"), "{detail}");
            }
            other => panic!("expected NumericValueOutOfRange, got {other:?}"),
        }
    }

    #[test]
    fn partial_aggregate_prefix_column() {
        let rows = make_rows(&[("x", 1, 1.0)]);
        let aggregates = vec![make_spec("COUNT", "*", "cnt")];
        let result = execute_partial_aggregate(
            rows,
            &["category".to_string()],
            &aggregates,
            &[],
            &CrsContext::builtin_only(),
        )
        .unwrap();
        assert_eq!(result.columns[0], "__partial");
        assert_eq!(result.rows[0][0], Value::Bool(true));
    }

    #[test]
    fn group_by_computed_expression_key() {
        // GROUP BY on a computed key (count + count) rather than a bare column:
        // rows with counts 1 and 3 collapse into distinct groups 2 and 6, while
        // the two rows with count 1 share a group.
        let rows = make_rows(&[("a", 1, 10.0), ("b", 1, 20.0), ("c", 3, 5.0)]);
        let aggregates = vec![make_spec("COUNT", "*", "cnt")];

        let doubled = GroupKeySpec {
            output_name: "doubled".to_string(),
            field: None,
            expr: Some(SqlExpr::BinaryOp {
                left: Box::new(SqlExpr::Column("count".to_string())),
                op: BinaryOp::Add,
                right: Box::new(SqlExpr::Column("count".to_string())),
            }),
        };

        let group_by = [doubled];
        let result = execute_aggregate(
            rows,
            plain_plan(&group_by, &aggregates),
            &CrsContext::builtin_only(),
        )
        .unwrap();

        assert_eq!(result.columns[0], "doubled");
        assert_eq!(result.rows.len(), 2);

        let mut got: Vec<(i64, i64)> = result
            .rows
            .iter()
            .filter_map(|r| match (&r[0], &r[1]) {
                (Value::Integer(k), Value::Integer(n)) => Some((*k, *n)),
                _ => None,
            })
            .collect();
        got.sort_unstable();
        assert_eq!(got, vec![(2, 2), (6, 1)]);
    }

    fn columns_only(columns: &[&str]) -> QueryResult {
        QueryResult {
            columns: columns.iter().map(|c| c.to_string()).collect(),
            rows: Vec::new(),
            rows_affected: 0,
            command: None,
        }
    }

    #[test]
    fn group_key_aliases_rename_only_the_aliased_keys() {
        let mut result = columns_only(&["group_0", "region", "count"]);
        apply_group_key_aliases(&mut result, 2, &[Some("day".into()), None]);
        assert_eq!(result.columns, vec!["day", "region", "count"]);
    }

    #[test]
    fn a_group_key_alias_an_aggregate_holds_keeps_the_row_name() {
        let mut result = columns_only(&["group_0", "n"]);
        apply_group_key_aliases(&mut result, 1, &[Some("n".into())]);
        assert_eq!(result.columns, vec!["group_0", "n"]);
    }

    /// A computed key lands under its row name, and a sort key and a HAVING
    /// filter that name it read the key's value.
    #[test]
    fn sort_and_having_read_a_computed_key_by_its_row_name() {
        let rows = make_rows(&[("b", 1, 1.0), ("A", 1, 1.0), ("a", 1, 1.0), ("c", 1, 1.0)]);
        let aggregates = vec![make_spec("COUNT", "*", "count(*)")];
        let lowered = GroupKeySpec {
            output_name: "group_0".to_string(),
            field: None,
            expr: Some(SqlExpr::Function {
                name: "lower".to_string(),
                args: vec![SqlExpr::Column("category".to_string())],
            }),
        };
        let having_filter = ScanFilter {
            field: "group_0".into(),
            op: nodedb_query::scan_filter::FilterOp::Ne,
            value: Value::String("c".into()),
            clauses: Vec::new(),
            expr: None,
        };
        let having_bytes = zerompk::to_msgpack_vec(&vec![having_filter]).unwrap();
        let group_by = [lowered];
        let sort_keys = [SortKeySpec {
            expr: SqlExpr::Column("group_0".to_string()),
            ascending: true,
            nulls_first: false,
        }];
        let result = execute_aggregate(
            rows,
            AggregatePlan {
                group_by: &group_by,
                aggregates: &aggregates,
                filters: &[],
                having: &having_bytes,
                sort_keys: &sort_keys,
                grouping_sets: &[],
            },
            &CrsContext::builtin_only(),
        )
        .unwrap();
        assert_eq!(result.columns, vec!["group_0", "count(*)"]);
        assert_eq!(
            result.rows,
            vec![
                vec![Value::String("a".into()), Value::Integer(2)],
                vec![Value::String("b".into()), Value::Integer(1)],
            ]
        );
    }
}
