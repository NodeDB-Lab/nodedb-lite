// SPDX-License-Identifier: Apache-2.0

//! SQL expressions use the shared planner-to-row evaluator conversion.

use crate::error::LiteError;
use nodedb_query::expr::types::SqlExpr as QExpr;
use nodedb_sql::types_expr::SqlExpr as SExpr;

pub(crate) fn convert_sql_expr(expr: &SExpr) -> Result<QExpr, LiteError> {
    nodedb_sql::query_expr::convert_sql_expr(expr).map_err(LiteError::from)
}

pub(crate) fn convert_sql_expr_with_source(
    expr: &SExpr,
    source_refs: &[String],
) -> Result<QExpr, LiteError> {
    nodedb_sql::query_expr::convert_sql_expr_with_source(expr, source_refs).map_err(LiteError::from)
}

type ColumnResolver<'a> = dyn Fn(&str) -> Result<String, LiteError> + 'a;

pub(crate) fn convert_sql_expr_qualified(
    expr: &SExpr,
    resolve: &ColumnResolver<'_>,
) -> Result<QExpr, LiteError> {
    nodedb_sql::query_expr::convert_sql_expr_qualified(expr, resolve)
}

#[cfg(test)]
mod tests {
    use nodedb_sql::types_expr::SqlValue;
    use nodedb_types::Value;

    use super::*;

    fn col(name: &str) -> SExpr {
        SExpr::Column {
            table: None,
            name: name.into(),
        }
    }

    fn lit(v: i64) -> SExpr {
        SExpr::Literal(SqlValue::Int(v))
    }

    fn eval(expr: &SExpr, n: i64) -> Value {
        let doc = Value::Object(std::collections::HashMap::from([
            ("n".to_string(), Value::Integer(n)),
            ("s".to_string(), Value::String("alpha".into())),
        ]));
        convert_sql_expr(expr)
            .expect("lower")
            .eval(&doc, &nodedb_crs::CrsContext::builtin_only())
            .expect("eval")
    }

    #[test]
    fn in_lowers_to_an_or_of_equalities() {
        let expr = SExpr::InList {
            expr: Box::new(col("n")),
            list: vec![lit(1), lit(3)],
            negated: false,
        };
        assert_eq!(eval(&expr, 3), Value::Bool(true));
        assert_eq!(eval(&expr, 2), Value::Bool(false));
    }

    #[test]
    fn not_in_and_an_empty_list_follow_origin() {
        let not_in = SExpr::InList {
            expr: Box::new(col("n")),
            list: vec![lit(1)],
            negated: true,
        };
        assert_eq!(eval(&not_in, 2), Value::Bool(true));
        let empty = SExpr::InList {
            expr: Box::new(col("n")),
            list: Vec::new(),
            negated: false,
        };
        assert_eq!(eval(&empty, 1), Value::Bool(false));
    }

    #[test]
    fn like_and_not_like_lower_to_the_like_function() {
        let like = |negated, case_insensitive, pattern: &str| SExpr::Like {
            expr: Box::new(col("s")),
            pattern: Box::new(SExpr::Literal(SqlValue::String(pattern.into()))),
            negated,
            case_insensitive,
            escape: None,
        };
        assert_eq!(eval(&like(false, false, "al%"), 0), Value::Bool(true));
        assert_eq!(eval(&like(true, false, "al%"), 0), Value::Bool(false));
        assert_eq!(eval(&like(false, true, "AL%"), 0), Value::Bool(true));
        assert_eq!(eval(&like(false, false, "AL%"), 0), Value::Bool(false));
    }

    #[test]
    fn an_array_with_a_column_element_is_built_per_row() {
        let expr = SExpr::ArrayLiteral(vec![col("n"), lit(1)]);
        assert_eq!(
            eval(&expr, 7),
            Value::Array(vec![Value::Integer(7), Value::Integer(1)])
        );
        let literal = SExpr::ArrayLiteral(vec![lit(1), lit(2)]);
        assert_eq!(
            convert_sql_expr(&literal).expect("lower"),
            QExpr::Literal(Value::Array(vec![Value::Integer(1), Value::Integer(2)]))
        );
    }

    #[test]
    fn source_qualified_column_reads_the_joined_source_key() {
        let qualified = |table: &str| SExpr::Column {
            table: Some(table.into()),
            name: "qty".into(),
        };
        let refs = vec!["s".to_string(), "stock".to_string()];
        assert_eq!(
            convert_sql_expr_with_source(&qualified("stock"), &refs).expect("lower"),
            QExpr::Column("s.qty".into())
        );
        assert_eq!(
            convert_sql_expr_with_source(&qualified("t"), &refs).expect("lower"),
            QExpr::Column("qty".into())
        );
        assert_eq!(
            convert_sql_expr(&qualified("s")).expect("lower"),
            QExpr::Column("qty".into())
        );
    }

    #[test]
    fn between_is_inclusive() {
        let expr = SExpr::Between {
            expr: Box::new(col("n")),
            low: Box::new(lit(2)),
            high: Box::new(lit(4)),
            negated: false,
        };
        assert_eq!(eval(&expr, 2), Value::Bool(true));
        assert_eq!(eval(&expr, 4), Value::Bool(true));
        assert_eq!(eval(&expr, 5), Value::Bool(false));
    }
}
