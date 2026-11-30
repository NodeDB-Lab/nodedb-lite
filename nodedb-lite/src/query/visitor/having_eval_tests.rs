// SPDX-License-Identifier: Apache-2.0

use nodedb_sql::types_expr::SqlValue;

use super::*;

fn crs() -> CrsContext<'static> {
    CrsContext::builtin_only()
}

fn comparison(field: &str, op: CompareOp, value: SqlValue) -> Filter {
    Filter {
        expr: FilterExpr::Comparison {
            field: field.into(),
            op,
            value,
        },
    }
}

/// The `k` of each group `having` keeps, over groups whose `total` is
/// NULL, 5 and 10.
fn kept(having: Filter) -> Vec<String> {
    let result = QueryResult {
        columns: vec!["k".into(), "total".into()],
        rows: vec![
            vec![Value::String("g_null".into()), Value::Null],
            vec![Value::String("g5".into()), Value::Integer(5)],
            vec![Value::String("g10".into()), Value::Integer(10)],
        ],
        rows_affected: 0,
        command: None,
    };
    apply_having_result(result, &[having], &HashMap::new(), &crs())
        .expect("having")
        .rows
        .into_iter()
        .map(|row| match &row[0] {
            Value::String(k) => k.clone(),
            other => format!("{other:?}"),
        })
        .collect()
}

#[test]
fn a_field_the_group_row_lacks_reads_null() {
    assert!(kept(comparison("absent", CompareOp::Gt, SqlValue::Int(1))).is_empty());
    assert!(
        kept(Filter {
            expr: FilterExpr::Not(Box::new(comparison(
                "absent",
                CompareOp::Gt,
                SqlValue::Int(1)
            ))),
        })
        .is_empty()
    );
    assert_eq!(
        kept(Filter {
            expr: FilterExpr::IsNull {
                field: "absent".into(),
            },
        }),
        ["g_null", "g5", "g10"]
    );
    let absent_plus_one = Filter {
        expr: FilterExpr::Expr(SqlExpr::BinaryOp {
            left: Box::new(SqlExpr::BinaryOp {
                left: Box::new(SqlExpr::Column {
                    table: None,
                    name: "absent".into(),
                }),
                op: BinaryOp::Add,
                right: Box::new(SqlExpr::Literal(SqlValue::Int(1))),
            }),
            op: BinaryOp::Gt,
            right: Box::new(SqlExpr::Literal(SqlValue::Int(0))),
        }),
    };
    assert!(kept(absent_plus_one).is_empty());
}

#[test]
fn a_decimal_literal_compares_by_value() {
    let half = rust_decimal::Decimal::new(55, 1);
    assert_eq!(
        kept(comparison("total", CompareOp::Gt, SqlValue::Decimal(half))),
        ["g10"]
    );
}

#[test]
fn a_comparison_with_a_null_group_value_is_unknown() {
    let gt = || comparison("total", CompareOp::Gt, SqlValue::Int(6));
    assert_eq!(kept(gt()), ["g10"]);
    assert_eq!(
        kept(Filter {
            expr: FilterExpr::Not(Box::new(gt())),
        }),
        ["g5"]
    );
    assert_eq!(
        kept(comparison("total", CompareOp::Ne, SqlValue::Int(5))),
        ["g10"]
    );
    assert!(kept(comparison("total", CompareOp::Eq, SqlValue::Null)).is_empty());
}

#[test]
fn in_and_or_follow_three_valued_logic() {
    let in_list = || Filter {
        expr: FilterExpr::InList {
            field: "total".into(),
            values: vec![SqlValue::Int(5), SqlValue::Null],
        },
    };
    assert_eq!(kept(in_list()), ["g5"]);
    assert!(
        kept(Filter {
            expr: FilterExpr::Not(Box::new(in_list())),
        })
        .is_empty()
    );
    let or = Filter {
        expr: FilterExpr::Or(vec![
            comparison("total", CompareOp::Gt, SqlValue::Int(6)),
            comparison("k", CompareOp::Eq, SqlValue::String("g_null".into())),
        ]),
    };
    assert_eq!(kept(or), ["g_null", "g10"]);
}

#[test]
fn arithmetic_over_a_null_group_value_is_unknown() {
    let column = |name: &str| SqlExpr::Column {
        table: None,
        name: name.into(),
    };
    let plus_one_gt_six = SqlExpr::BinaryOp {
        left: Box::new(SqlExpr::BinaryOp {
            left: Box::new(column("total")),
            op: BinaryOp::Add,
            right: Box::new(SqlExpr::Literal(SqlValue::Int(1))),
        }),
        op: BinaryOp::Gt,
        right: Box::new(SqlExpr::Literal(SqlValue::Int(6))),
    };
    assert_eq!(
        kept(Filter {
            expr: FilterExpr::Expr(plus_one_gt_six),
        }),
        ["g10"]
    );
}

#[test]
fn an_integer_result_past_the_bigint_range_fails_the_statement() {
    let column = |name: &str| SqlExpr::Column {
        table: None,
        name: name.into(),
    };
    let over = |op: BinaryOp, operand: i64| Filter {
        expr: FilterExpr::Expr(SqlExpr::BinaryOp {
            left: Box::new(SqlExpr::BinaryOp {
                left: Box::new(column("total")),
                op,
                right: Box::new(SqlExpr::Literal(SqlValue::Int(operand))),
            }),
            op: BinaryOp::Gt,
            right: Box::new(SqlExpr::Literal(SqlValue::Int(0))),
        }),
    };
    let result = QueryResult {
        columns: vec!["total".into()],
        rows: vec![vec![Value::Integer(10)]],
        rows_affected: 0,
        command: None,
    };
    for (op, operand) in [
        (BinaryOp::Add, i64::MAX),
        (BinaryOp::Sub, i64::MIN),
        (BinaryOp::Mul, i64::MAX),
    ] {
        let error = apply_having_result(
            result.clone(),
            &[over(op, operand)],
            &HashMap::new(),
            &crs(),
        )
        .expect_err("the result is past the bigint range");
        assert!(
            matches!(error, LiteError::NumericValueOutOfRange { .. }),
            "{op:?}: {error}"
        );
    }
    let division = Filter {
        expr: FilterExpr::Expr(SqlExpr::BinaryOp {
            left: Box::new(SqlExpr::BinaryOp {
                left: Box::new(column("total")),
                op: BinaryOp::Div,
                right: Box::new(SqlExpr::Literal(SqlValue::Int(0))),
            }),
            op: BinaryOp::Gt,
            right: Box::new(SqlExpr::Literal(SqlValue::Int(0))),
        }),
    };
    assert!(apply_having_result(result, &[division], &HashMap::new(), &crs()).is_err());
}

fn total() -> SqlExpr {
    SqlExpr::Column {
        table: None,
        name: "total".into(),
    }
}

fn binary(left: SqlExpr, op: BinaryOp, right: SqlExpr) -> Filter {
    Filter {
        expr: FilterExpr::Expr(SqlExpr::BinaryOp {
            left: Box::new(left),
            op,
            right: Box::new(right),
        }),
    }
}

#[test]
fn is_distinct_from_treats_a_null_group_value_as_a_value() {
    let null = || SqlExpr::Literal(SqlValue::Null);
    let five = || SqlExpr::Literal(SqlValue::Int(5));
    assert_eq!(
        kept(binary(total(), BinaryOp::IsDistinctFrom, null())),
        ["g5", "g10"]
    );
    assert_eq!(
        kept(binary(total(), BinaryOp::IsNotDistinctFrom, null())),
        ["g_null"]
    );
    assert_eq!(
        kept(binary(total(), BinaryOp::IsDistinctFrom, five())),
        ["g_null", "g10"]
    );
    assert_eq!(
        kept(binary(total(), BinaryOp::IsNotDistinctFrom, five())),
        ["g5"]
    );
}

#[test]
fn a_scalar_function_over_a_group_value_evaluates() {
    let abs_total = SqlExpr::Function {
        name: "abs".into(),
        args: vec![total()],
        distinct: false,
    };
    assert_eq!(
        kept(binary(
            abs_total,
            BinaryOp::Gt,
            SqlExpr::Literal(SqlValue::Int(6))
        )),
        ["g10"]
    );
}

#[test]
fn a_non_boolean_predicate_is_a_datatype_mismatch() {
    let result = QueryResult {
        columns: vec!["total".into()],
        rows: vec![vec![Value::Integer(10)]],
        rows_affected: 0,
        command: None,
    };
    let sum = binary(total(), BinaryOp::Add, SqlExpr::Literal(SqlValue::Int(1)));
    let error = apply_having_result(result, &[sum], &HashMap::new(), &crs())
        .expect_err("an integer is no truth value");
    assert!(
        matches!(error, LiteError::DatatypeMismatch { .. }),
        "{error}"
    );
}

/// Text against a number reads as that number. Text that does not
/// read, and a bool, are incomparable with a number: the comparison is
/// UNKNOWN, so neither it nor its negation keeps a group.
#[test]
fn a_mixed_kind_comparison_follows_the_sql_order() {
    assert_eq!(
        kept(comparison(
            "total",
            CompareOp::Eq,
            SqlValue::String("5".into())
        )),
        ["g5"]
    );
    for literal in [SqlValue::String("abc".into()), SqlValue::Bool(true)] {
        let eq = || comparison("total", CompareOp::Eq, literal.clone());
        assert!(kept(eq()).is_empty(), "{literal:?}");
        assert!(
            kept(Filter {
                expr: FilterExpr::Not(Box::new(eq())),
            })
            .is_empty(),
            "{literal:?}"
        );
    }
}

#[test]
fn eval_over_row_resolves_agg_keys_and_whole_row_lazily() {
    let total_val = Value::Integer(15);
    let dept_val = Value::String("eng".into());
    let row = HashMap::from([("dept", &dept_val), ("total", &total_val)]);
    let agg_map = HashMap::from([("sum(salary)".to_string(), "total".to_string())]);

    let case_expr = SqlExpr::Case {
        operand: None,
        when_then: vec![(
            SqlExpr::BinaryOp {
                left: Box::new(SqlExpr::Column {
                    table: None,
                    name: "sum(salary)".into(),
                }),
                op: BinaryOp::Gt,
                right: Box::new(SqlExpr::Literal(SqlValue::Int(10))),
            },
            SqlExpr::Column {
                table: None,
                name: "dept".into(),
            },
        )],
        else_expr: None,
    };
    assert_eq!(
        eval_over_row(&case_expr, &row, &agg_map, &crs()).unwrap(),
        Value::String("eng".into())
    );

    let whole_expr = SqlExpr::Function {
        name: "to_jsonb".into(),
        args: vec![SqlExpr::Column {
            table: None,
            name: WHOLE_ROW_COLUMN.into(),
        }],
        distinct: false,
    };
    let obj = eval_over_row(&whole_expr, &row, &agg_map, &crs()).unwrap();
    assert_eq!(obj.get("dept"), Some(&Value::String("eng".into())));
    assert_eq!(obj.get("total"), Some(&Value::Integer(15)));
    assert_eq!(obj.get("sum(salary)"), Some(&Value::Integer(15)));
}
