// SPDX-License-Identifier: Apache-2.0

use super::*;
use nodedb_query::{
    expr::{BinaryOp, SqlExpr},
    scan_filter::FilterOp,
};

fn row(fields: &[(&str, Value)]) -> HashMap<String, Value> {
    fields
        .iter()
        .map(|(name, value)| ((*name).into(), value.clone()))
        .collect()
}

fn predicate(expr: SqlExpr) -> ScanFilter {
    ScanFilter {
        field: String::new(),
        op: FilterOp::Expr,
        value: Value::Null,
        clauses: Vec::new(),
        expr: Some(expr),
    }
}

fn compare(column: &str, op: BinaryOp, value: i64) -> SqlExpr {
    SqlExpr::BinaryOp {
        left: Box::new(SqlExpr::Column(column.into())),
        op,
        right: Box::new(SqlExpr::Literal(Value::Integer(value))),
    }
}

#[test]
fn residual_acceptance_controls_outer_rows() {
    let on = [("l.key".into(), "r.key".into())];
    let left_columns = ["l.key".into(), "l.value".into()];
    let right_columns = ["r.key".into(), "r.value".into()];
    for residual_value in [Value::Bool(false), Value::Null, Value::Bool(true)] {
        for kind in ["inner", "left", "right", "full"] {
            let residual = predicate(SqlExpr::Literal(residual_value.clone()));
            let result = execute(
                vec![row(&[
                    ("l.key", Value::Integer(1)),
                    ("l.value", Value::Integer(10)),
                ])],
                vec![row(&[
                    ("r.key", Value::Integer(1)),
                    ("r.value", Value::Integer(20)),
                ])],
                None,
                None,
                &JoinSpec {
                    on: &on,
                    join_type: kind,
                    residual: Some(&residual),
                    left_columns: &left_columns,
                    right_columns: &right_columns,
                    ..Default::default()
                },
                &CrsContext::builtin_only(),
            )
            .expect("join");
            let accepted = residual_value == Value::Bool(true);
            let count = if accepted {
                1
            } else {
                match kind {
                    "inner" => 0,
                    "full" => 2,
                    _ => 1,
                }
            };
            assert_eq!(result.rows.len(), count, "{kind} {residual_value:?}");
            assert_eq!(result.columns, ["l.key", "l.value", "r.key", "r.value"]);
            if !accepted {
                for values in result.rows {
                    assert!(
                        values[..2].iter().all(|value| matches!(value, Value::Null))
                            || values[2..].iter().all(|value| matches!(value, Value::Null))
                    );
                }
            }
        }
    }
}

#[test]
fn accepted_duplicate_prevents_extra_left_extension() {
    let on = [("l.key".into(), "r.key".into())];
    let residual = predicate(compare("r.value", BinaryOp::Gt, 0));
    let result = execute(
        vec![row(&[("l.key", Value::Integer(1))])],
        vec![
            row(&[("r.key", Value::Integer(1)), ("r.value", Value::Integer(0))]),
            row(&[("r.key", Value::Integer(1)), ("r.value", Value::Integer(2))]),
        ],
        None,
        None,
        &JoinSpec {
            on: &on,
            join_type: "left",
            residual: Some(&residual),
            ..Default::default()
        },
        &CrsContext::builtin_only(),
    )
    .expect("join");
    assert_eq!(
        result.rows,
        [vec![
            Value::Integer(1),
            Value::Integer(1),
            Value::Integer(2)
        ]]
    );
}

#[test]
fn where_rejection_does_not_restore_outer_rows_and_limit_counts_kept_rows() {
    let filters = zerompk::to_msgpack_vec(&vec![predicate(compare("r.value", BinaryOp::Gt, 1))])
        .expect("filters");
    let left = vec![row(&[("l.key", Value::Integer(1))])];
    let right = vec![
        row(&[("r.value", Value::Integer(0))]),
        row(&[("r.value", Value::Integer(2))]),
    ];
    let result = execute(
        left.clone(),
        right,
        None,
        None,
        &JoinSpec {
            join_type: "left",
            sql_limit: Some(1),
            post_filters: &filters,
            ..Default::default()
        },
        &CrsContext::builtin_only(),
    )
    .expect("join");
    assert_eq!(result.rows, [vec![Value::Integer(1), Value::Integer(2)]]);
    let rejected = execute(
        left,
        vec![row(&[("r.value", Value::Integer(0))])],
        None,
        None,
        &JoinSpec {
            join_type: "left",
            post_filters: &filters,
            ..Default::default()
        },
        &CrsContext::builtin_only(),
    )
    .expect("join");
    assert!(rejected.rows.is_empty());
}

#[test]
fn null_and_missing_components_never_match() {
    let on = [("l.a".into(), "r.a".into()), ("l.b".into(), "r.b".into())];
    for fields in [
        vec![("l.a", Value::Integer(1)), ("l.b", Value::Null)],
        vec![("l.a", Value::Integer(1))],
    ] {
        let result = execute(
            vec![row(&fields)],
            vec![row(&[("r.a", Value::Integer(1)), ("r.b", Value::Null)])],
            None,
            None,
            &JoinSpec {
                on: &on,
                join_type: "inner",
                ..Default::default()
            },
            &CrsContext::builtin_only(),
        )
        .expect("join");
        assert!(result.rows.is_empty());
    }
}

#[test]
fn predicate_truth_coercion_and_errors_use_scan_evaluation() {
    for (value, accepted) in [
        (Value::Null, false),
        (Value::Bool(false), false),
        (Value::Integer(0), false),
        (Value::String(String::new()), false),
        (Value::Integer(2), true),
        (Value::String("yes".into()), true),
        (Value::Array(Vec::new()), true),
    ] {
        let residual = predicate(SqlExpr::Literal(value));
        let result = execute(
            vec![HashMap::new()],
            vec![HashMap::new()],
            None,
            None,
            &JoinSpec {
                join_type: "inner",
                residual: Some(&residual),
                ..Default::default()
            },
            &CrsContext::builtin_only(),
        )
        .expect("join");
        assert_eq!(result.rows.len(), usize::from(accepted));
    }
    let residual = predicate(SqlExpr::BinaryOp {
        left: Box::new(SqlExpr::Literal(Value::Integer(1))),
        op: BinaryOp::Div,
        right: Box::new(SqlExpr::Literal(Value::Integer(0))),
    });
    assert!(
        execute(
            vec![HashMap::new()],
            vec![HashMap::new()],
            None,
            None,
            &JoinSpec {
                join_type: "inner",
                residual: Some(&residual),
                ..Default::default()
            },
            &CrsContext::builtin_only()
        )
        .is_err()
    );
}

#[test]
fn schema_survives_empty_inputs_and_zero_limit() {
    let left_columns = ["l.id".into()];
    let right_columns = ["r.id".into()];
    for limit in [Some(0), None] {
        let result = execute(
            Vec::new(),
            Vec::new(),
            None,
            None,
            &JoinSpec {
                join_type: "full",
                left_columns: &left_columns,
                right_columns: &right_columns,
                sql_limit: limit,
                ..Default::default()
            },
            &CrsContext::builtin_only(),
        )
        .expect("join");
        assert_eq!(result.columns, ["l.id", "r.id"]);
        assert!(result.rows.is_empty());
    }
    let result = execute(
        vec![row(&[("l.id", Value::Integer(1))])],
        vec![row(&[("r.id", Value::Integer(1))])],
        None,
        None,
        &JoinSpec {
            join_type: "inner",
            sql_limit: Some(0),
            ..Default::default()
        },
        &CrsContext::builtin_only(),
    )
    .expect("join");
    assert!(result.rows.is_empty());
}

#[test]
fn duplicate_projection_labels_preserve_order_and_missing_values() {
    use nodedb_physical::physical_plan::query::JoinProjection;
    let projection = [
        JoinProjection {
            source: "r.value".into(),
            output: "same".into(),
        },
        JoinProjection {
            source: "l.value".into(),
            output: "same".into(),
        },
        JoinProjection {
            source: "r.absent".into(),
            output: "same".into(),
        },
    ];
    let result = execute(
        vec![row(&[("l.value", Value::Integer(10))])],
        vec![row(&[("r.value", Value::Integer(5))])],
        None,
        None,
        &JoinSpec {
            join_type: "inner",
            projection: &projection,
            ..Default::default()
        },
        &CrsContext::builtin_only(),
    )
    .expect("projected join");
    assert_eq!(result.columns, ["same", "same", "same"]);
    assert_eq!(
        result.rows,
        [vec![Value::Integer(5), Value::Integer(10), Value::Null]]
    );
}

#[test]
fn semi_and_anti_evaluate_residuals_after_an_accepted_candidate() {
    let on = [("l.key".into(), "r.key".into())];
    let residual = predicate(SqlExpr::BinaryOp {
        left: Box::new(SqlExpr::Literal(Value::Integer(1))),
        op: BinaryOp::Div,
        right: Box::new(SqlExpr::Column("r.divisor".into())),
    });
    for kind in ["semi", "anti"] {
        let result = execute(
            vec![row(&[("l.key", Value::Integer(1))])],
            vec![
                row(&[
                    ("r.key", Value::Integer(1)),
                    ("r.divisor", Value::Integer(1)),
                ]),
                row(&[
                    ("r.key", Value::Integer(1)),
                    ("r.divisor", Value::Integer(0)),
                ]),
            ],
            None,
            None,
            &JoinSpec {
                on: &on,
                join_type: kind,
                residual: Some(&residual),
                sql_limit: Some(1),
                ..Default::default()
            },
            &CrsContext::builtin_only(),
        );
        assert!(
            matches!(result, Err(LiteError::Query(detail)) if detail == nodedb_query::EvalError::DivisionByZero.to_string()),
            "{kind}"
        );
    }
}

#[test]
fn semi_and_anti_without_residual_use_existence_and_filter_before_limit() {
    let on = [("l.key".into(), "r.key".into())];
    let filters = zerompk::to_msgpack_vec(&vec![predicate(compare("l.value", BinaryOp::Gt, 0))])
        .expect("filters");
    for kind in ["semi", "anti"] {
        let key = if kind == "semi" { 1 } else { 2 };
        let result = execute(
            vec![
                row(&[
                    ("l.key", Value::Integer(key)),
                    ("l.value", Value::Integer(0)),
                ]),
                row(&[
                    ("l.key", Value::Integer(key)),
                    ("l.value", Value::Integer(2)),
                ]),
            ],
            vec![row(&[("r.key", Value::Integer(1))]); 1024],
            None,
            None,
            &JoinSpec {
                on: &on,
                join_type: kind,
                post_filters: &filters,
                sql_limit: Some(1),
                ..Default::default()
            },
            &CrsContext::builtin_only(),
        )
        .expect("existence join");
        assert_eq!(result.columns, ["l.key", "l.value"]);
        assert_eq!(
            result.rows,
            [vec![Value::Integer(key), Value::Integer(2)]],
            "{kind}"
        );
    }
}
