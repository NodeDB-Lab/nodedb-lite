// SPDX-License-Identifier: Apache-2.0
//! RecursiveValue — iterative expression evaluation for value-generating CTEs.
//!
//! Implements `WITH RECURSIVE cte(cols) AS (VALUES(init) UNION [ALL] SELECT step FROM cte
//! WHERE condition)` where no underlying collection is scanned. Column values are
//! produced purely by expression evaluation on the previous row.

use std::collections::{HashMap, HashSet};

use nodedb_crs::CrsContext;
use nodedb_query::expr_parse::parser::parse_generated_expr;
use nodedb_query::value_ops::is_truthy;
use nodedb_types::result::QueryResult;
use nodedb_types::value::Value;

use crate::error::LiteError;
use crate::query::query_ops::joins::common::maps_to_result;

/// The recursive CTE a [`execute_recursive_value`] call evaluates.
pub struct RecursiveValueSpec<'a> {
    pub cte_name: &'a str,
    pub columns: &'a [String],
    pub init_exprs: &'a [String],
    pub step_exprs: &'a [String],
    pub condition: Option<&'a str>,
    pub max_depth: usize,
    pub distinct: bool,
}

/// Iterative expression evaluation for value-generating recursive CTEs.
///
/// Evaluates `init_exprs` once to produce the anchor row, then iterates:
/// bind the previous row as column variables, evaluate `condition` (stop when
/// false), evaluate `step_exprs` to get the next row.  Stops at `max_depth`
/// iterations (returns a typed error when exceeded) or when `condition` is
/// false.  Deduplicates if `distinct` is true.
///
/// The function is synchronous: a CRS context is not `Sync`, so an async
/// function that borrows one is not `Send`.
pub fn execute_recursive_value(
    spec: &RecursiveValueSpec<'_>,
    crs: &CrsContext<'_>,
) -> Result<QueryResult, LiteError> {
    let RecursiveValueSpec {
        cte_name,
        columns,
        init_exprs,
        step_exprs,
        condition,
        max_depth,
        distinct,
    } = *spec;
    if columns.len() != init_exprs.len() || columns.len() != step_exprs.len() {
        return Err(LiteError::Storage {
            detail: format!(
                "recursive CTE '{cte_name}': columns/init_exprs/step_exprs length mismatch \
                 (columns={}, init={}, step={})",
                columns.len(),
                init_exprs.len(),
                step_exprs.len(),
            ),
        });
    }

    // Parse anchor expressions.
    let init_parsed: Vec<_> = init_exprs
        .iter()
        .map(|e| parse_expr_text(cte_name, e))
        .collect::<Result<_, _>>()?;

    // Parse step expressions.
    let step_parsed: Vec<_> = step_exprs
        .iter()
        .map(|e| parse_expr_text(cte_name, e))
        .collect::<Result<_, _>>()?;

    // Parse condition if present.
    let cond_parsed = condition
        .map(|c| parse_expr_text(cte_name, c))
        .transpose()?;

    let effective_max = if max_depth == 0 { 100 } else { max_depth };

    let mut accumulator: Vec<HashMap<String, Value>> = Vec::new();
    let mut seen: HashSet<String> = HashSet::new();

    // Evaluate anchor row against an empty document.
    let empty_doc = Value::Object(HashMap::new());
    let anchor_row = eval_exprs(&init_parsed, &empty_doc, columns, crs)?;
    maybe_push(&mut accumulator, &mut seen, anchor_row.clone(), distinct)?;

    let mut current_row = anchor_row;

    for iter in 0..usize::MAX {
        if iter >= effective_max {
            return Err(LiteError::Storage {
                detail: format!("recursive CTE '{cte_name}' exceeded max_depth={effective_max}"),
            });
        }

        let doc = Value::Object(current_row.clone());

        // Evaluate condition; stop when false (or absent after first anchor).
        if let Some(cond) = &cond_parsed {
            let result = cond.eval(&doc, crs)?;
            if !is_truthy(&result) {
                break;
            }
        } else {
            // No condition: run exactly one step (anchor only) — but that was
            // already done, so we stop if we've already added at least one row.
            if !accumulator.is_empty() {
                break;
            }
        }

        let next_row = eval_exprs(&step_parsed, &doc, columns, crs)?;
        // When distinct, a duplicate step row means fixed point — stop.
        if distinct {
            let key = row_dedup_key(&next_row)?;
            if seen.contains(&key) {
                break;
            }
        }
        maybe_push(&mut accumulator, &mut seen, next_row.clone(), distinct)?;
        current_row = next_row;
    }

    Ok(maps_to_result(accumulator))
}

// ── Helpers ─────────────────────────────────────────────────────────────────

fn parse_expr_text(
    cte_name: &str,
    text: &str,
) -> Result<nodedb_query::expr::types::SqlExpr, LiteError> {
    parse_generated_expr(text)
        .map(|(expr, _)| expr)
        .map_err(|e| LiteError::Storage {
            detail: format!("recursive CTE '{cte_name}': failed to parse expr '{text}': {e}"),
        })
}

fn eval_exprs(
    exprs: &[nodedb_query::expr::types::SqlExpr],
    doc: &Value,
    columns: &[String],
    crs: &CrsContext<'_>,
) -> Result<HashMap<String, Value>, LiteError> {
    columns
        .iter()
        .zip(exprs.iter())
        .map(|(col, expr)| Ok((col.clone(), expr.eval(doc, crs)?)))
        .collect()
}

fn maybe_push(
    acc: &mut Vec<HashMap<String, Value>>,
    seen: &mut HashSet<String>,
    row: HashMap<String, Value>,
    distinct: bool,
) -> Result<(), LiteError> {
    if distinct {
        let key = row_dedup_key(&row)?;
        if seen.contains(&key) {
            return Ok(());
        }
        seen.insert(key);
    }
    acc.push(row);
    Ok(())
}

/// The identity a step row deduplicates by: its canonical row identity, so
/// `1.5` and `1.50` are one row.
fn row_dedup_key(row: &HashMap<String, Value>) -> Result<String, LiteError> {
    crate::query::value_identity::named_row_identity(row)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Counter CTE: VALUES(1) UNION ALL SELECT n+1 FROM cte WHERE n < 10.
    #[test]
    fn test_recursive_value_counter_1_to_10() {
        let columns = vec!["n".to_string()];
        let init = vec!["1".to_string()];
        let step = vec!["n + 1".to_string()];

        let spec = RecursiveValueSpec {
            cte_name: "counter",
            columns: &columns,
            init_exprs: &init,
            step_exprs: &step,
            condition: Some("n < 10"),
            max_depth: 50,
            distinct: false,
        };
        let result = execute_recursive_value(&spec, &CrsContext::builtin_only()).unwrap();

        // Rows: n = 1, 2, ..., 10.
        assert_eq!(result.rows.len(), 10, "expected 10 rows (1 through 10)");
        let n_col = result.columns.iter().position(|c| c == "n").unwrap();
        let first = &result.rows[0][n_col];
        let last = &result.rows[9][n_col];
        assert_eq!(*first, Value::Integer(1));
        assert_eq!(*last, Value::Integer(10));
    }

    /// Distinct deduplication: all step values are the same constant, so only
    /// the anchor should appear.
    #[test]
    fn test_recursive_value_distinct_deduplication() {
        // init = 5, step = 5, condition = n < 10 — step never changes n.
        // Without distinct: would loop to max_depth producing [5, 5, 5, ...].
        // With distinct: stops after anchor because the next row is a duplicate.
        let columns = vec!["n".to_string()];
        let init = vec!["5".to_string()];
        let step = vec!["5".to_string()]; // constant

        let spec = RecursiveValueSpec {
            cte_name: "dup_cte",
            columns: &columns,
            init_exprs: &init,
            step_exprs: &step,
            condition: Some("n < 10"),
            max_depth: 20,
            distinct: true,
        };
        let result = execute_recursive_value(&spec, &CrsContext::builtin_only()).unwrap();

        // Only the anchor row should appear (dedup eliminates identical step rows).
        assert_eq!(result.rows.len(), 1);
    }
}
