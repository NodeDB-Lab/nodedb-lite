// SPDX-License-Identifier: Apache-2.0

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
        rls_filters: &[],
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
            rls_filters: &[],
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
            rls_filters: &[],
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

#[test]
fn computed_aggregate_and_sort_expression_evaluate_over_borrowed_rows() {
    let rows = make_rows(&[("a", 2, 10.0), ("a", 3, 20.0), ("b", 1, 5.0)]);
    let aggregates = vec![AggregateSpec {
        function: "SUM".to_string(),
        alias: "weighted".to_string(),
        user_alias: None,
        field: String::new(),
        expr: Some(SqlExpr::BinaryOp {
            left: Box::new(SqlExpr::Column("count".to_string())),
            op: BinaryOp::Mul,
            right: Box::new(SqlExpr::Column("price".to_string())),
        }),
        param: None,
    }];
    let sort_keys = [SortKeySpec {
        expr: SqlExpr::BinaryOp {
            left: Box::new(SqlExpr::Column("weighted".to_string())),
            op: BinaryOp::Add,
            right: Box::new(SqlExpr::Literal(Value::Float(1.0))),
        },
        ascending: false,
        nulls_first: false,
    }];
    let result = execute_aggregate(
        rows,
        AggregatePlan {
            group_by: &[GroupKeySpec::column("category")],
            aggregates: &aggregates,
            filters: &[],
            rls_filters: &[],
            having: &[],
            sort_keys: &sort_keys,
            grouping_sets: &[],
        },
        &CrsContext::builtin_only(),
    )
    .unwrap();
    assert_eq!(
        result.rows,
        vec![
            vec![Value::String("a".into()), Value::Float(80.0)],
            vec![Value::String("b".into()), Value::Float(5.0)],
        ]
    );
}
