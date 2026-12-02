// SPDX-License-Identifier: Apache-2.0
//! The ON subqueries of a LEFT JOIN LATERAL: run once, tested per merged row.
//!
//! Each subquery runs once, before the outer loop. A correlated subquery
//! runs decorrelated: its rows carry each correlation column under a working
//! key. Each test then reads the subquery's rows in one of these forms:
//! - A semi or anti test files the rows by inner key and probes each merged
//!   row by its merged keys. A pair matches when every key pair orders
//!   `Equal` under `Value::sql_order`.
//! - A `NOT IN` test follows SQL null semantics over every row. A NULL or
//!   incomparable pair is UNKNOWN and drops the merged row.
//! - A correlated `NOT IN` groups the rows by correlation identity and
//!   applies the null semantics within every group the merged row's
//!   correlation values match.
//! - An uncorrelated scalar reads its one value once.
//! - A correlated scalar indexes the rows by correlation keys and reads the
//!   merged row's one row when the row reaches the comparisons.
//!
//! A merged row takes the IN, NOT IN and EXISTS tests first. The scalar
//! comparisons then run over the merged row with every scalar value
//! attached under its row field.

use std::cell::RefCell;
use std::collections::HashMap;

use nodedb_crs::CrsContext;
use nodedb_physical::physical_plan::{LateralOnSubquery, LateralOnTest};
use nodedb_query::join_match::{JoinBuckets, MatchScratch};
use nodedb_query::scan_filter::ScanFilter;
use nodedb_sql::types::{LateralOnKind, SqlPlan};
use nodedb_types::value::Value;

use crate::error::LiteError;
use crate::query::engine::LiteQueryEngine;
use crate::query::statement_rows::ExecutionContext;
use crate::storage::engine::StorageEngine;

use super::joins::common::{decode_filters, file_rows, join_key, rows_to_maps};
use super::joins::null_aware::NotInBuild;
use super::joins::null_aware_correlated::CorrelatedNotIn;
use super::joins::scalar_cross::{ScalarKeyIndex, check_scalar_rows};
use super::lateral_top_k::{execute_nested_plan, passes_on};

/// How a keyed test reads its probe.
enum Keyed {
    /// `IN` and `EXISTS`: some subquery row matches.
    Semi(JoinBuckets),
    /// `NOT EXISTS`: no subquery row matches.
    Anti(JoinBuckets),
    /// `NOT IN`: no subquery row matches or possibly matches through a NULL.
    AntiNullAware(NotInBuild),
    /// Correlated `NOT IN`: the null semantics of `NOT IN` within the merged
    /// row's group. The merged keys end with the value key.
    AntiNullAwareCorrelated(CorrelatedNotIn),
}

/// One keyed test: the subquery's rows by their inner keys.
struct KeyedTest {
    /// The merged-row fields each probe reads, in key order.
    merged_keys: Vec<String>,
    keyed: Keyed,
    /// Probe buffers, reused across merged rows.
    scratch: RefCell<MatchScratch>,
}

/// One correlated scalar: the subquery's rows by their correlation keys.
struct KeyedScalar {
    /// The merged-row fields each probe reads, in key order.
    merged_keys: Vec<String>,
    rows: Vec<HashMap<String, Value>>,
    index: ScalarKeyIndex,
    /// The field each subquery row carries the value under.
    value_field: String,
    /// The field the comparisons read the value from.
    row_field: String,
    /// The field each subquery row carries its group's `count(*)` under.
    present_field: String,
    /// The field the comparisons read the presence marker from.
    present_row_field: String,
}

impl KeyedScalar {
    /// Attach to `row` the value and presence marker of the one subquery row
    /// that `merged` matches. No match attaches NULL to both. Two or more
    /// matches are a `LiteError::CardinalityViolation`.
    fn attach(
        &self,
        merged: &HashMap<String, Value>,
        row: &mut HashMap<String, Value>,
    ) -> Result<(), LiteError> {
        let matched = self.index.matched(&self.rows, merged, &self.merged_keys)?;
        let (value, present) = match matched {
            Some(found) => (
                field_or_null(found, &self.value_field),
                field_or_null(found, &self.present_field),
            ),
            None => (Value::Null, Value::Null),
        };
        row.insert(self.row_field.clone(), value);
        row.insert(self.present_row_field.clone(), present);
        Ok(())
    }
}

/// The value of `field` in `row`. A missing field is NULL.
fn field_or_null(row: &HashMap<String, Value>, field: &str) -> Value {
    row.get(field).cloned().unwrap_or(Value::Null)
}

/// The ON subqueries of one LATERAL join, ready to test merged rows.
#[derive(Default)]
pub(crate) struct OnSubqueryTests {
    keyed: Vec<KeyedTest>,
    keyed_scalars: Vec<KeyedScalar>,
    /// Every uncorrelated scalar value, keyed by the field each comparison
    /// reads it from.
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
    /// The tests of `results`. An uncorrelated scalar subquery of more than
    /// one row is a `LiteError::CardinalityViolation`.
    pub(crate) fn build<'a>(
        results: impl IntoIterator<Item = OnSubqueryRows<'a>>,
    ) -> Result<Self, LiteError> {
        let mut tests = Self::default();
        for result in results {
            tests.comparisons.extend(result.comparisons);
            let (merged_keys, inner_keys): (Vec<String>, Vec<String>) =
                result.keys.iter().cloned().unzip();
            let keyed = match result.test {
                LateralOnTest::Semi => Keyed::Semi(file_rows(&result.rows, &inner_keys)),
                LateralOnTest::Anti => Keyed::Anti(file_rows(&result.rows, &inner_keys)),
                LateralOnTest::AntiNullAware => {
                    Keyed::AntiNullAware(NotInBuild::new(&result.rows, &inner_keys, false)?)
                }
                LateralOnTest::AntiNullAwareCorrelated => Keyed::AntiNullAwareCorrelated(
                    CorrelatedNotIn::build(&result.rows, &inner_keys)?,
                ),
                LateralOnTest::Scalar {
                    value_field,
                    row_field,
                } => {
                    let value = scalar_value(&result.rows, value_field)?;
                    tests.scalars.insert(row_field.clone(), value);
                    continue;
                }
                LateralOnTest::ScalarKeyed {
                    value_field,
                    row_field,
                    present_field,
                    present_row_field,
                } => {
                    let index = ScalarKeyIndex::build(&result.rows, &inner_keys);
                    tests.keyed_scalars.push(KeyedScalar {
                        merged_keys,
                        rows: result.rows,
                        index,
                        value_field: value_field.clone(),
                        row_field: row_field.clone(),
                        present_field: present_field.clone(),
                        present_row_field: present_row_field.clone(),
                    });
                    continue;
                }
            };
            tests.keyed.push(KeyedTest {
                merged_keys,
                keyed,
                scratch: RefCell::default(),
            });
        }
        Ok(tests)
    }

    /// Whether the merged row `merged` passes every ON subquery.
    ///
    /// A correlated scalar whose key matches two or more subquery rows is a
    /// `LiteError::CardinalityViolation`. Only a merged row that reaches the
    /// comparisons reads its key.
    pub(crate) fn pass(
        &self,
        merged: &HashMap<String, Value>,
        crs: &CrsContext<'_>,
    ) -> Result<bool, LiteError> {
        for test in &self.keyed {
            let keys = test.merged_keys.as_slice();
            let passes = match &test.keyed {
                Keyed::Semi(rows) => has_match(rows, &test.scratch, merged, keys),
                Keyed::Anti(rows) => !has_match(rows, &test.scratch, merged, keys),
                Keyed::AntiNullAware(build) => {
                    build.keeps(merged, keys, |indices| Ok(!indices.is_empty()))?
                }
                Keyed::AntiNullAwareCorrelated(groups) => groups.keeps(merged, keys)?,
            };
            if !passes {
                return Ok(false);
            }
        }
        if self.comparisons.is_empty() {
            return Ok(true);
        }
        if self.scalars.is_empty() && self.keyed_scalars.is_empty() {
            return passes_on(merged, &self.comparisons, crs);
        }
        let mut row = merged.clone();
        row.extend(self.scalars.iter().map(|(k, v)| (k.clone(), v.clone())));
        for scalar in &self.keyed_scalars {
            scalar.attach(merged, &mut row)?;
        }
        passes_on(&row, &self.comparisons, crs)
    }
}

/// Whether some row of `rows` matches the key of `row` over `keys`. A NULL
/// key matches nothing.
fn has_match(
    rows: &JoinBuckets,
    scratch: &RefCell<MatchScratch>,
    row: &HashMap<String, Value>,
    keys: &[String],
) -> bool {
    let mut scratch = scratch.borrow_mut();
    rows.matches_into(&join_key(row, keys), &mut scratch);
    !scratch.hits.is_empty()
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
        LateralOnKind::AntiNullAwareCorrelated => LateralOnTest::AntiNullAwareCorrelated,
        LateralOnKind::Scalar {
            value_field,
            row_field,
        } => LateralOnTest::Scalar {
            value_field: value_field.clone(),
            row_field: row_field.clone(),
        },
        LateralOnKind::ScalarKeyed {
            value_field,
            row_field,
            present_field,
            present_row_field,
        } => LateralOnTest::ScalarKeyed {
            value_field: value_field.clone(),
            row_field: row_field.clone(),
            present_field: present_field.clone(),
            present_row_field: present_row_field.clone(),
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

    /// Keyed tests match by `sql_order`: text that reads as a number equals
    /// it, two strings compare as text, and a pair with no order is UNKNOWN
    /// for `NOT IN`.
    #[test]
    fn keyed_tests_match_by_sql_order() {
        let keys = amount_keys();
        let s = |v: &str| Value::String(v.into());
        let semi = tests_of(
            amounts(&[s("5"), s("abc")]),
            &keys,
            &LateralOnTest::Semi,
            Vec::new(),
        )
        .expect("build");
        assert!(passes(&semi, &merged(Value::Integer(5))));
        assert!(passes(&semi, &merged(Value::Float(5.0))));
        assert!(!passes(&semi, &merged(s("5.0"))), "'5.0' <> '5' as text");
        assert!(passes(&semi, &merged(s("abc"))));

        let anti = tests_of(
            amounts(&[Value::Integer(5)]),
            &keys,
            &LateralOnTest::Anti,
            Vec::new(),
        )
        .expect("build");
        assert!(!passes(&anti, &merged(s("5.0"))));
        assert!(passes(&anti, &merged(s("abc"))));

        let not_in = tests_of(
            amounts(&[s("5")]),
            &keys,
            &LateralOnTest::AntiNullAware,
            Vec::new(),
        )
        .expect("build");
        assert!(!passes(&not_in, &merged(Value::Integer(5))));
        assert!(passes(&not_in, &merged(s("5.0"))));
        assert!(passes(&not_in, &merged(s("abc"))));

        let incomparable = tests_of(
            amounts(&[Value::Bool(true)]),
            &keys,
            &LateralOnTest::AntiNullAware,
            Vec::new(),
        )
        .expect("build");
        assert!(
            !passes(&incomparable, &merged(Value::Integer(5))),
            "5 = true is unknown"
        );
        assert!(passes(&incomparable, &merged(Value::Bool(false))));

        let correlated = correlated_not_in(vec![
            grouped(s("5"), Value::Integer(1)),
            grouped(Value::Integer(5), Value::Integer(2)),
        ]);
        assert!(!passes(
            &correlated,
            &user_row(Value::Integer(5), Value::Integer(1))
        ));
        assert!(!passes(
            &correlated,
            &user_row(Value::Integer(5), Value::Integer(2))
        ));
        assert!(passes(
            &correlated,
            &user_row(Value::Integer(5), Value::Integer(3))
        ));
        assert!(
            passes(&correlated, &user_row(s("5.0"), Value::Integer(1))),
            "'5.0' reads the group 5, never the group '5'"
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

    fn text(s: &str) -> Value {
        Value::String(s.into())
    }

    /// A merged row of user `id` with lateral amount `amount`.
    fn user_row(id: Value, amount: Value) -> HashMap<String, Value> {
        row(&[("u.id", id), ("x.amount", amount)])
    }

    /// A subquery row of correlation `c` and value `v`.
    fn grouped(c: Value, v: Value) -> HashMap<String, Value> {
        row(&[("c", c), ("v", v)])
    }

    /// `x.amount NOT IN (SELECT v ... WHERE c = u.id)`: correlation key
    /// first, value key last.
    fn correlated_not_in_keys() -> Vec<(String, String)> {
        vec![
            ("u.id".to_string(), "c".to_string()),
            ("x.amount".to_string(), "v".to_string()),
        ]
    }

    fn correlated_not_in(rows: Vec<HashMap<String, Value>>) -> OnSubqueryTests {
        let keys = correlated_not_in_keys();
        tests_of(
            rows,
            &keys,
            &LateralOnTest::AntiNullAwareCorrelated,
            Vec::new(),
        )
        .expect("build")
    }

    #[test]
    fn a_correlated_not_in_reads_the_merged_rows_own_group() {
        let tests = correlated_not_in(vec![
            grouped(text("u1"), Value::Integer(10)),
            grouped(text("u2"), Value::Integer(20)),
        ]);
        assert!(!passes(&tests, &user_row(text("u1"), Value::Integer(10))));
        assert!(
            passes(&tests, &user_row(text("u1"), Value::Integer(20))),
            "u2's value is outside u1's group"
        );
    }

    #[test]
    fn a_correlated_not_in_passes_a_null_correlation_key() {
        let tests = correlated_not_in(vec![
            grouped(text("u1"), Value::Integer(10)),
            grouped(Value::Null, Value::Integer(5)),
        ]);
        assert!(
            passes(&tests, &user_row(Value::Null, Value::Integer(10))),
            "a NULL correlation key reads an empty group"
        );
        assert!(
            passes(&tests, &user_row(text("u3"), Value::Integer(5))),
            "a subquery row with a NULL correlation key joins no group"
        );
    }

    #[test]
    fn a_correlated_not_in_passes_an_empty_group_even_for_a_null_value() {
        let tests = correlated_not_in(vec![grouped(text("u1"), Value::Integer(10))]);
        assert!(passes(&tests, &user_row(text("u3"), Value::Null)));
        let empty = correlated_not_in(Vec::new());
        assert!(passes(&empty, &user_row(text("u1"), Value::Integer(10))));
    }

    #[test]
    fn a_correlated_not_in_rejects_a_null_value_or_a_group_holding_a_null() {
        let tests = correlated_not_in(vec![
            grouped(text("u1"), Value::Integer(10)),
            grouped(text("u2"), Value::Null),
            grouped(text("u2"), Value::Integer(20)),
        ]);
        assert!(
            !passes(&tests, &user_row(text("u1"), Value::Null)),
            "a NULL value against a non-empty group is unknown"
        );
        assert!(
            !passes(&tests, &user_row(text("u2"), Value::Integer(5))),
            "a NULL in the group makes NOT IN unknown"
        );
    }

    #[test]
    fn a_correlated_not_in_without_keys_is_refused() {
        let built = tests_of(
            Vec::new(),
            &[],
            &LateralOnTest::AntiNullAwareCorrelated,
            Vec::new(),
        );
        assert!(matches!(built, Err(LiteError::DataException { .. })));
    }

    #[test]
    fn a_correlated_in_is_a_semi_test_on_the_correlation_and_value_keys() {
        let keys = correlated_not_in_keys();
        let rows = vec![
            grouped(text("u1"), Value::Integer(30)),
            grouped(text("u2"), Value::Null),
        ];
        let tests = tests_of(rows, &keys, &LateralOnTest::Semi, Vec::new()).expect("build");
        assert!(passes(&tests, &user_row(text("u1"), Value::Integer(30))));
        assert!(
            !passes(&tests, &user_row(text("u3"), Value::Integer(30))),
            "u1's value is outside u3's group"
        );
        assert!(!passes(&tests, &user_row(text("u2"), Value::Integer(5))));
    }

    fn keyed_scalar_test() -> LateralOnTest {
        LateralOnTest::ScalarKeyed {
            value_field: "v".into(),
            row_field: "q.v".into(),
            present_field: "p".into(),
            present_row_field: "q.p".into(),
        }
    }

    fn user_key() -> Vec<(String, String)> {
        vec![("u.id".to_string(), "c".to_string())]
    }

    /// `x.amount < q.v`.
    fn below_keyed() -> Vec<ScanFilter> {
        vec![ScanFilter {
            field: "x.amount".into(),
            op: FilterOp::LtColumn,
            value: Value::String("q.v".into()),
            clauses: Vec::new(),
            expr: None,
        }]
    }

    /// `q.p IS NULL`: the merged row's group has no subquery row.
    fn absent_keyed() -> Vec<ScanFilter> {
        vec![ScanFilter {
            field: "q.p".into(),
            op: FilterOp::IsNull,
            value: Value::Null,
            clauses: Vec::new(),
            expr: None,
        }]
    }

    /// The subquery rows: u1's maximum is 30 with presence 2, and u2 holds
    /// two rows.
    fn keyed_rows() -> Vec<HashMap<String, Value>> {
        vec![
            row(&[
                ("c", text("u1")),
                ("v", Value::Integer(30)),
                ("p", Value::Integer(2)),
            ]),
            grouped(text("u2"), Value::Integer(1)),
            grouped(text("u2"), Value::Integer(2)),
        ]
    }

    #[test]
    fn a_keyed_scalar_compares_each_row_with_its_own_value() {
        let keys = user_key();
        let tests =
            tests_of(keyed_rows(), &keys, &keyed_scalar_test(), below_keyed()).expect("build");
        assert!(passes(&tests, &user_row(text("u1"), Value::Integer(10))));
        assert!(!passes(&tests, &user_row(text("u1"), Value::Integer(30))));
    }

    #[test]
    fn a_keyed_scalar_with_no_row_for_its_key_attaches_null() {
        let keys = user_key();
        let below =
            tests_of(keyed_rows(), &keys, &keyed_scalar_test(), below_keyed()).expect("build");
        assert!(
            !passes(&below, &user_row(text("u3"), Value::Integer(10))),
            "a NULL value makes the comparison unknown"
        );
        let absent =
            tests_of(keyed_rows(), &keys, &keyed_scalar_test(), absent_keyed()).expect("build");
        assert!(passes(&absent, &user_row(text("u3"), Value::Integer(10))));
        assert!(
            passes(&absent, &user_row(Value::Null, Value::Integer(10))),
            "a NULL key matches no subquery row"
        );
        assert!(
            !passes(&absent, &user_row(text("u1"), Value::Integer(10))),
            "u1's row carries its presence marker"
        );
    }

    #[test]
    fn a_keyed_scalar_row_without_a_presence_field_attaches_null() {
        let keys = user_key();
        let rows = vec![grouped(text("u1"), Value::Integer(30))];
        let absent = tests_of(rows, &keys, &keyed_scalar_test(), absent_keyed()).expect("build");
        assert!(passes(&absent, &user_row(text("u1"), Value::Integer(10))));
    }

    #[test]
    fn a_keyed_scalar_of_several_rows_fails_only_for_a_key_a_row_reads() {
        let keys = user_key();
        let tests =
            tests_of(keyed_rows(), &keys, &keyed_scalar_test(), below_keyed()).expect("build");
        let error = tests
            .pass(
                &user_row(text("u2"), Value::Integer(0)),
                &CrsContext::builtin_only(),
            )
            .expect_err("u2 holds two subquery rows");
        assert!(
            matches!(&error, LiteError::CardinalityViolation { detail }
                if detail == "more than one row returned by a subquery used as an expression"),
            "{error:?}"
        );
        assert!(passes(&tests, &user_row(text("u1"), Value::Integer(10))));
    }

    #[test]
    fn a_keyed_scalar_is_not_read_by_a_row_an_earlier_test_rejects() {
        let tests = OnSubqueryTests::build([
            OnSubqueryRows {
                rows: amounts(&[Value::Integer(10)]),
                keys: &amount_keys(),
                test: &LateralOnTest::Semi,
                comparisons: Vec::new(),
            },
            OnSubqueryRows {
                rows: keyed_rows(),
                keys: &user_key(),
                test: &keyed_scalar_test(),
                comparisons: below_keyed(),
            },
        ])
        .expect("build");
        assert!(
            !passes(&tests, &user_row(text("u2"), Value::Integer(0))),
            "the IN test rejects the row before its scalar key is read"
        );
    }

    #[test]
    fn a_keyed_scalar_and_an_uncorrelated_scalar_both_reach_the_comparisons() {
        let mut comparisons = below_keyed();
        // `x.amount > s.v`.
        comparisons.push(ScanFilter {
            field: "x.amount".into(),
            op: FilterOp::GtColumn,
            value: Value::String("s.v".into()),
            clauses: Vec::new(),
            expr: None,
        });
        let tests = OnSubqueryTests::build([
            OnSubqueryRows {
                rows: vec![row(&[("v", Value::Integer(5))])],
                keys: &[],
                test: &scalar_test(),
                comparisons: Vec::new(),
            },
            OnSubqueryRows {
                rows: keyed_rows(),
                keys: &user_key(),
                test: &keyed_scalar_test(),
                comparisons,
            },
        ])
        .expect("build");
        assert!(passes(&tests, &user_row(text("u1"), Value::Integer(10))));
        assert!(!passes(&tests, &user_row(text("u1"), Value::Integer(5))));
        assert!(!passes(&tests, &user_row(text("u1"), Value::Integer(30))));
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
            on_test(&LateralOnKind::AntiNullAwareCorrelated),
            LateralOnTest::AntiNullAwareCorrelated
        );
        assert_eq!(
            on_test(&LateralOnKind::Scalar {
                value_field: "v".into(),
                row_field: "s.v".into(),
            }),
            scalar_test()
        );
        assert_eq!(
            on_test(&LateralOnKind::ScalarKeyed {
                value_field: "v".into(),
                row_field: "q.v".into(),
                present_field: "p".into(),
                present_row_field: "q.p".into(),
            }),
            keyed_scalar_test()
        );
    }
}
