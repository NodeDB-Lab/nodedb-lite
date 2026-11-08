//! Projection behavior coverage.

use super::*;
use crate::sequence::LiteSequenceDef;
use nodedb_sql::types_expr::SqlExpr as SExpr;
use nodedb_sql::types_expr::{BinaryOp, SqlValue};

fn registry_with(name: &str) -> LiteSequenceRegistry {
    let reg = LiteSequenceRegistry::new();
    reg.register(LiteSequenceDef {
        name: name.to_string(),
        start_value: 1,
        increment: 1,
        min_value: 1,
        max_value: i64::MAX,
        cycle: false,
    });
    reg
}

fn strict_result() -> QueryResult {
    QueryResult {
        columns: vec!["id".into(), "price".into(), "qty".into()],
        rows: vec![
            vec![Value::Integer(1), Value::Integer(10), Value::Integer(2)],
            vec![Value::Integer(2), Value::Integer(5), Value::Integer(3)],
        ],
        rows_affected: 0,
        command: None,
    }
}

fn col(name: &str) -> SExpr {
    SExpr::Column {
        table: None,
        name: name.to_string(),
    }
}

fn accessor(name: &str, sequence: &str) -> SExpr {
    SExpr::Function {
        name: name.to_string(),
        args: vec![SExpr::Literal(SqlValue::String(sequence.to_string()))],
        distinct: false,
    }
}

#[test]
fn computed_projection_is_evaluated_per_row() {
    let mut result = strict_result();
    let projection = vec![
        Projection::Column("id".into()),
        Projection::Computed {
            expr: SExpr::BinaryOp {
                left: Box::new(col("price")),
                op: BinaryOp::Mul,
                right: Box::new(col("qty")),
            },
            alias: "total".into(),
        },
    ];
    project_scan_result(
        &mut result,
        &projection,
        &[],
        &LiteSequenceRegistry::new(),
        &CrsContext::builtin_only(),
    )
    .expect("project");
    assert_eq!(result.columns, vec!["id".to_string(), "total".to_string()]);
    assert_eq!(result.rows[0], vec![Value::Integer(1), Value::Integer(20)]);
    assert_eq!(result.rows[1], vec![Value::Integer(2), Value::Integer(15)]);
}

#[test]
fn schemaless_document_fields_project_by_name() {
    let mut result = QueryResult {
        columns: vec!["id".into(), "document".into()],
        rows: vec![vec![
            Value::String("d1".into()),
            Value::Bytes(
                crate::nodedb::convert::encode_document_fields(&std::collections::HashMap::from([
                    ("name".into(), Value::String("Ann".into())),
                    ("age".into(), Value::Integer(30)),
                ]))
                .expect("native document"),
            ),
        ]],
        rows_affected: 0,
        command: None,
    };
    let projection = vec![
        Projection::Column("t.name".into()),
        Projection::Column("id".into()),
    ];
    project_scan_result_shaped(
        &mut result,
        &projection,
        &[],
        &LiteSequenceRegistry::new(),
        &CrsContext::builtin_only(),
        RowShape::NativeDocumentEnvelope,
    )
    .expect("project");
    assert_eq!(result.columns, vec!["name".to_string(), "id".to_string()]);
    assert_eq!(
        result.rows[0],
        vec![Value::String("Ann".into()), Value::String("d1".into())]
    );
}

#[test]
fn nextval_advances_once_per_row_in_order() {
    let mut result = strict_result();
    let projection = vec![
        Projection::CpComputed {
            expr: accessor("nextval", "s"),
            alias: "n".into(),
        },
        Projection::Column("id".into()),
    ];
    project_scan_result(
        &mut result,
        &projection,
        &[],
        &registry_with("s"),
        &CrsContext::builtin_only(),
    )
    .expect("project");
    assert_eq!(result.columns, vec!["n".to_string(), "id".to_string()]);
    assert_eq!(result.rows[0], vec![Value::Integer(1), Value::Integer(1)]);
    assert_eq!(result.rows[1], vec![Value::Integer(2), Value::Integer(2)]);
}

#[test]
fn currval_reads_the_same_rows_nextval() {
    let mut result = strict_result();
    let projection = vec![
        Projection::CpComputed {
            expr: accessor("nextval", "s"),
            alias: "n".into(),
        },
        Projection::CpComputed {
            expr: accessor("currval", "s"),
            alias: "c".into(),
        },
    ];
    project_scan_result(
        &mut result,
        &projection,
        &[],
        &registry_with("s"),
        &CrsContext::builtin_only(),
    )
    .expect("project");
    assert_eq!(result.rows[1], vec![Value::Integer(2), Value::Integer(2)]);
}

#[test]
fn unknown_sequence_is_an_error() {
    let mut result = strict_result();
    let projection = vec![Projection::CpComputed {
        expr: accessor("nextval", "missing"),
        alias: "n".into(),
    }];
    let err = project_scan_result(
        &mut result,
        &projection,
        &[],
        &LiteSequenceRegistry::new(),
        &CrsContext::builtin_only(),
    )
    .expect_err("unknown sequence");
    assert!(err.to_string().contains("does not exist"), "{err}");
}

#[test]
fn star_alone_keeps_scan_shape() {
    let mut result = strict_result();
    project_scan_result(
        &mut result,
        &[Projection::Star],
        &[],
        &LiteSequenceRegistry::new(),
        &CrsContext::builtin_only(),
    )
    .expect("project");
    assert_eq!(result.columns.len(), 3);
}
