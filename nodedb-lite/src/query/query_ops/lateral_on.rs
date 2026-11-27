// SPDX-License-Identifier: Apache-2.0
//! The ON subqueries of a LEFT JOIN LATERAL: run once, tested per merged row.
//!
//! Each subquery runs once, before the outer loop. A semi or anti test keeps
//! the encoded inner keys of the subquery's rows and probes each merged row
//! by its merged keys. A `NOT IN` test follows SQL null semantics. A scalar
//! test reads the one value and attaches it to the merged row before the
//! scalar comparisons run.

use std::collections::{HashMap, HashSet};

use nodedb_crs::CrsContext;
use nodedb_physical::physical_plan::{LateralOnSubquery, LateralOnTest};
use nodedb_query::scan_filter::ScanFilter;
use nodedb_sql::types::{LateralOnKind, SqlPlan};
use nodedb_types::value::Value;

use crate::error::LiteError;
use crate::query::engine::LiteQueryEngine;
use crate::query::statement_rows::ExecutionContext;
use crate::storage::engine::StorageEngine;

use super::joins::common::{decode_filters, encoded_join_key, rows_to_maps};
use super::joins::null_aware::NotInBuild;
use super::joins::scalar_cross::check_scalar_rows;
use super::lateral_top_k::{execute_nested_plan, passes_on};

/// How a keyed test reads its probe.
enum Keyed {
    /// `IN` and `EXISTS`: some subquery row matches.
    Semi(HashSet<Vec<u8>>),
    /// `NOT EXISTS`: no subquery row matches.
    Anti(HashSet<Vec<u8>>),
    /// `NOT IN`: no subquery row matches or possibly matches through a NULL.
    AntiNullAware(NotInBuild),
}

/// One keyed test: the subquery's rows by their inner keys.
struct KeyedTest {
    /// The merged-row fields each probe reads, in key order.
    merged_keys: Vec<String>,
    keyed: Keyed,
}

/// The ON subqueries of one LATERAL join, ready to test merged rows.
#[derive(Default)]
pub(crate) struct OnSubqueryTests {
    keyed: Vec<KeyedTest>,
    /// Every scalar value, keyed by the field each comparison reads it from.
    scalars: HashMap<String, Value>,
    /// The scalar comparisons, over the merged row with `scalars` attached.
    comparisons: Vec<ScanFilter>,
}

/// One ON subquery's rows and the test a merged row takes against them.
pub(crate) struct OnSubqueryRows<'a> {
    pub rows: Vec<HashMap<String, Value>>,
    /// `(merged_field, inner_field)` pairs.
    pub keys: &'a [(String, String)],
    pub test: &'a LateralOnTest,
    /// The scalar comparisons the subquery carries. Empty for most tests.
    pub comparisons: Vec<ScanFilter>,
}

impl OnSubqueryTests {
    /// The tests of `results`. A scalar subquery of more than one row is a
    /// `LiteError::CardinalityViolation`.
    pub(crate) fn build<'a>(
        results: impl IntoIterator<Item = OnSubqueryRows<'a>>,
    ) -> Result<Self, LiteError> {
        let mut tests = Self::default();
        for result in results {
            tests.comparisons.extend(result.comparisons);
            let (merged_keys, inner_keys): (Vec<String>, Vec<String>) =
                result.keys.iter().cloned().unzip();
            let keyed = match result.test {
                LateralOnTest::Semi => Keyed::Semi(key_set(&result.rows, &inner_keys)?),
                LateralOnTest::Anti => Keyed::Anti(key_set(&result.rows, &inner_keys)?),
                LateralOnTest::AntiNullAware => {
                    Keyed::AntiNullAware(NotInBuild::new(&result.rows, &inner_keys)?)
                }
                LateralOnTest::Scalar {
                    value_field,
                    row_field,
                } => {
                    let value = scalar_value(&result.rows, value_field)?;
                    tests.scalars.insert(row_field.clone(), value);
                    continue;
                }
            };
            tests.keyed.push(KeyedTest { merged_keys, keyed });
        }
        Ok(tests)
    }

    /// Whether the merged row `merged` passes every ON subquery.
    pub(crate) fn pass(
        &self,
        merged: &HashMap<String, Value>,
        crs: &CrsContext<'_>,
    ) -> Result<bool, LiteError> {
        for test in &self.keyed {
            let keys = test.merged_keys.as_slice();
            let passes = match &test.keyed {
                Keyed::Semi(set) => probe(set, merged, keys)?,
                Keyed::Anti(set) => !probe(set, merged, keys)?,
                Keyed::AntiNullAware(build) => {
                    build.keeps(merged, keys, |indices| Ok(!indices.is_empty()))?
                }
            };
            if !passes {
                return Ok(false);
            }
        }
        if self.comparisons.is_empty() {
            return Ok(true);
        }
        if self.scalars.is_empty() {
            return passes_on(merged, &self.comparisons, crs);
        }
        let mut row = merged.clone();
        row.extend(self.scalars.iter().map(|(k, v)| (k.clone(), v.clone())));
        passes_on(&row, &self.comparisons, crs)
    }
}

/// The encoded keys of `rows` over `keys`. A row with a NULL key matches
/// nothing, so the set leaves it out.
fn key_set(
    rows: &[HashMap<String, Value>],
    keys: &[String],
) -> Result<HashSet<Vec<u8>>, LiteError> {
    let mut set = HashSet::with_capacity(rows.len());
    for row in rows {
        if let Some(key) = encoded_join_key(row, keys)? {
            set.insert(key);
        }
    }
    Ok(set)
}

/// Whether `set` holds the key of `row` over `keys`. A NULL key matches
/// nothing.
fn probe(
    set: &HashSet<Vec<u8>>,
    row: &HashMap<String, Value>,
    keys: &[String],
) -> Result<bool, LiteError> {
    Ok(encoded_join_key(row, keys)?.is_some_and(|key| set.contains(&key)))
}

/// The value of a scalar subquery with `rows` as its result: NULL for no
/// row, the row's `value_field` for one row. More than one row is a
/// cardinality error.
fn scalar_value(rows: &[HashMap<String, Value>], value_field: &str) -> Result<Value, LiteError> {
    check_scalar_rows(rows)?;
    Ok(rows
        .first()
        .and_then(|row| row.get(value_field))
        .cloned()
        .unwrap_or(Value::Null))
}

/// Run each physical ON subquery once and build the tests a merged row
/// takes.
pub(crate) async fn physical_on_tests<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    on_subqueries: &[LateralOnSubquery],
) -> Result<OnSubqueryTests, LiteError> {
    let mut results = Vec::with_capacity(on_subqueries.len());
    for on in on_subqueries {
        results.push(OnSubqueryRows {
            rows: execute_nested_plan(engine, &on.plan).await?,
            keys: &on.keys,
            test: &on.test,
            comparisons: decode_filters(&on.filters)?,
        });
    }
    OnSubqueryTests::build(results)
}

/// One ON subquery of a SQL lateral plan, its comparisons compiled over the
/// merged row.
pub(crate) struct SqlOnSubquery {
    pub plan: SqlPlan,
    /// `(merged_field, inner_field)` pairs.
    pub keys: Vec<(String, String)>,
    pub test: LateralOnTest,
    pub comparisons: Vec<ScanFilter>,
}

/// Run each SQL ON subquery once, with the statement's lexical row
/// bindings, and build the tests a merged row takes.
pub(crate) async fn sql_on_tests<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    context: ExecutionContext<'_>,
    on_subqueries: &[SqlOnSubquery],
) -> Result<OnSubqueryTests, LiteError> {
    let mut results = Vec::with_capacity(on_subqueries.len());
    for on in on_subqueries {
        let rows = engine
            .execute_rows(&on.plan, context.clone())
            .await?
            .relational()?;
        results.push(OnSubqueryRows {
            rows: rows_to_maps(rows),
            keys: &on.keys,
            test: &on.test,
            comparisons: on.comparisons.clone(),
        });
    }
    OnSubqueryTests::build(results)
}

/// The test a merged row takes for the planner's `kind`.
pub(crate) fn on_test(kind: &LateralOnKind) -> LateralOnTest {
    match kind {
        LateralOnKind::Semi => LateralOnTest::Semi,
        LateralOnKind::Anti => LateralOnTest::Anti,
        LateralOnKind::AntiNullAware => LateralOnTest::AntiNullAware,
        LateralOnKind::Scalar {
            value_field,
            row_field,
        } => LateralOnTest::Scalar {
            value_field: value_field.clone(),
            row_field: row_field.clone(),
        },
    }
}

#[cfg(test)]
mod tests {
    use nodedb_query::scan_filter::FilterOp;

    use super::*;

    fn row(fields: &[(&str, Value)]) -> HashMap<String, Value> {
        fields
            .iter()
            .map(|(k, v)| (k.to_string(), v.clone()))
            .collect()
    }

    fn amounts(values: &[Value]) -> Vec<HashMap<String, Value>> {
        values
            .iter()
            .map(|v| row(&[("amount", v.clone())]))
            .collect()
    }

    fn merged(amount: Value) -> HashMap<String, Value> {
        row(&[("u.id", Value::String("u1".into())), ("x.amount", amount)])
    }

    fn amount_keys() -> Vec<(String, String)> {
        vec![("x.amount".to_string(), "amount".to_string())]
    }

    fn tests_of(
        rows: Vec<HashMap<String, Value>>,
        keys: &[(String, String)],
        test: &LateralOnTest,
        comparisons: Vec<ScanFilter>,
    ) -> Result<OnSubqueryTests, LiteError> {
        OnSubqueryTests::build([OnSubqueryRows {
            rows,
            keys,
            test,
            comparisons,
        }])
    }

    fn passes(tests: &OnSubqueryTests, row: &HashMap<String, Value>) -> bool {
        tests
            .pass(row, &CrsContext::builtin_only())
            .expect("ON subquery test")
    }

    #[test]
    fn a_semi_test_passes_a_row_whose_key_the_subquery_holds() {
        let keys = amount_keys();
        let rows = amounts(&[Value::Integer(30), Value::Integer(20), Value::Null]);
        let tests = tests_of(rows, &keys, &LateralOnTest::Semi, Vec::new()).expect("build");
        assert!(passes(&tests, &merged(Value::Integer(30))));
        assert!(!passes(&tests, &merged(Value::Integer(10))));
        assert!(
            !passes(&tests, &merged(Value::Null)),
            "a NULL key matches nothing"
        );
    }

    #[test]
    fn an_anti_test_passes_a_row_no_subquery_row_matches() {
        let keys = amount_keys();
        let rows = amounts(&[Value::Integer(30)]);
        let tests = tests_of(rows, &keys, &LateralOnTest::Anti, Vec::new()).expect("build");
        assert!(!passes(&tests, &merged(Value::Integer(30))));
        assert!(passes(&tests, &merged(Value::Integer(10))));
        assert!(
            passes(&tests, &merged(Value::Null)),
            "a NULL key matches nothing"
        );
    }

    #[test]
    fn an_uncorrelated_exists_passes_every_row_when_the_subquery_has_rows() {
        let some = tests_of(
            amounts(&[Value::Integer(1)]),
            &[],
            &LateralOnTest::Semi,
            Vec::new(),
        )
        .expect("build");
        assert!(passes(&some, &merged(Value::Integer(5))));
        let none = tests_of(Vec::new(), &[], &LateralOnTest::Semi, Vec::new()).expect("build");
        assert!(!passes(&none, &merged(Value::Integer(5))));
    }

    #[test]
    fn a_not_in_test_rejects_every_row_when_the_subquery_holds_a_null() {
        let keys = amount_keys();
        let plain = tests_of(
            amounts(&[Value::Integer(30)]),
            &keys,
            &LateralOnTest::AntiNullAware,
            Vec::new(),
        )
        .expect("build");
        assert!(passes(&plain, &merged(Value::Integer(10))));
        assert!(!passes(&plain, &merged(Value::Integer(30))));
        assert!(
            !passes(&plain, &merged(Value::Null)),
            "a NULL probe is unknown"
        );

        let with_null = tests_of(
            amounts(&[Value::Integer(30), Value::Null]),
            &keys,
            &LateralOnTest::AntiNullAware,
            Vec::new(),
        )
        .expect("build");
        assert!(!passes(&with_null, &merged(Value::Integer(10))));

        let empty =
            tests_of(Vec::new(), &keys, &LateralOnTest::AntiNullAware, Vec::new()).expect("build");
        assert!(
            passes(&empty, &merged(Value::Null)),
            "an empty subquery keeps every row"
        );
    }

    fn scalar_test() -> LateralOnTest {
        LateralOnTest::Scalar {
            value_field: "v".into(),
            row_field: "s.v".into(),
        }
    }

    /// `x.amount < s.v`.
    fn below_scalar() -> Vec<ScanFilter> {
        vec![ScanFilter {
            field: "x.amount".into(),
            op: FilterOp::LtColumn,
            value: Value::String("s.v".into()),
            clauses: Vec::new(),
            expr: None,
        }]
    }

    #[test]
    fn a_scalar_test_compares_each_row_with_the_one_value() {
        let rows = vec![row(&[("v", Value::Integer(30))])];
        let tests = tests_of(rows, &[], &scalar_test(), below_scalar()).expect("build");
        assert!(passes(&tests, &merged(Value::Integer(10))));
        assert!(!passes(&tests, &merged(Value::Integer(30))));
    }

    #[test]
    fn a_scalar_of_zero_rows_is_null_and_no_comparison_holds() {
        let tests = tests_of(Vec::new(), &[], &scalar_test(), below_scalar()).expect("build");
        assert!(!passes(&tests, &merged(Value::Integer(10))));
    }

    #[test]
    fn a_scalar_of_more_than_one_row_is_a_cardinality_violation() {
        let rows = vec![
            row(&[("v", Value::Integer(1))]),
            row(&[("v", Value::Integer(2))]),
        ];
        let error = tests_of(rows, &[], &scalar_test(), below_scalar())
            .err()
            .expect("two scalar rows are refused");
        assert!(
            matches!(&error, LiteError::CardinalityViolation { detail }
                if detail == "more than one row returned by a subquery used as an expression"),
            "{error:?}"
        );
    }

    #[test]
    fn on_test_maps_each_planner_kind() {
        assert_eq!(on_test(&LateralOnKind::Semi), LateralOnTest::Semi);
        assert_eq!(on_test(&LateralOnKind::Anti), LateralOnTest::Anti);
        assert_eq!(
            on_test(&LateralOnKind::AntiNullAware),
            LateralOnTest::AntiNullAware
        );
        assert_eq!(
            on_test(&LateralOnKind::Scalar {
                value_field: "v".into(),
                row_field: "s.v".into(),
            }),
            scalar_test()
        );
    }
}
