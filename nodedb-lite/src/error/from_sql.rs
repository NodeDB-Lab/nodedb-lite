// SPDX-License-Identifier: Apache-2.0

//! The class of each SQL planner error.

use nodedb_sql::SqlError;

use super::LiteError;

/// Exhaustive, so a new planner error picks its own class rather than
/// defaulting to a plan error.
impl From<SqlError> for LiteError {
    fn from(e: SqlError) -> Self {
        match e {
            // A value of the wrong kind for its column. `42804`.
            mismatch @ (SqlError::TypeMismatch { .. }
            | SqlError::VectorElementNotNumeric { .. }) => Self::TypeMismatch {
                collection: String::new(),
                detail: mismatch.to_string(),
            },
            // A value past the range of its type. `22003`.
            range @ (SqlError::ConstantOverflow { .. }
            | SqlError::NumericLiteralOutOfRange { .. }
            | SqlError::IntegerOutOfRange { .. }
            | SqlError::FloatOutOfRange { .. }
            | SqlError::DecimalOutOfRange { .. }) => Self::NumericValueOutOfRange {
                detail: range.to_string(),
            },
            // A constant the planner evaluated and could not compute. `22`.
            data @ (SqlError::DivisionByZero | SqlError::DataException { .. }) => {
                Self::DataException {
                    detail: data.to_string(),
                }
            }
            // A constant math call outside its domain. `2201E` or `2201F`.
            SqlError::MathDomain(fault) => Self::math_domain(fault),
            // A typed literal whose text spells no value. `22P02`.
            text @ SqlError::InvalidTextRepresentation { .. } => Self::InvalidTextRepresentation {
                detail: text.to_string(),
            },
            // A timestamp literal whose text spells no instant. `22007`.
            datetime @ SqlError::InvalidDatetimeFormat { .. } => Self::InvalidDatetimeFormat {
                detail: datetime.to_string(),
            },
            SqlError::UndefinedObject { kind, name } => Self::UndefinedObject {
                object: format!("{kind} \"{name}\""),
            },
            err @ SqlError::VectorIndexNotFound { .. } => Self::UndefinedObject {
                object: err.to_string(),
            },
            SqlError::ObjectNotInPrerequisiteState { object, detail } => {
                Self::ObjectNotReady { object, detail }
            }
            // A construct the planner refuses. `0A000`.
            SqlError::Unsupported { detail } | SqlError::FeatureNotSupported { detail } => {
                Self::Unsupported { detail }
            }
            // A statement the object's kind does not take, such as a write to
            // a continuous aggregate. Origin gives it the bad-request class.
            SqlError::WrongObjectType { detail } | SqlError::DuplicateColumn { detail } => {
                Self::BadRequest { detail }
            }
            // A position outside the SELECT list, or a key DISTINCT ON cannot
            // take. `42P10`. Lite errors carry no DETAIL line.
            SqlError::InvalidColumnReference { detail, .. } => Self::InvalidReference { detail },
            // A column outside GROUP BY and outside every aggregate. `42803`.
            // An aggregate in a clause that runs before the rows group. `42803`.
            grouping @ (SqlError::UngroupedColumn { .. } | SqlError::AggregateInClause { .. }) => {
                Self::InvalidReference {
                    detail: grouping.to_string(),
                }
            }
            // A clause value of a type the clause cannot use. `42804`.
            SqlError::DatatypeMismatch { detail } => Self::DatatypeMismatch { detail },
            // Refusals of a construct NodeDB does not implement. `0A000`.
            refused @ (SqlError::SequencePerRowUnsupported { .. }
            | SqlError::SearchFunctionOutsideSearch { .. }
            | SqlError::UnsupportedConstraint { .. }
            | SqlError::ConflictingEngineClause { .. }) => Self::Unsupported {
                detail: refused.to_string(),
            },
            // A clause reads a FROM-clause entry outside its scope. `42P01`.
            SqlError::InvalidFromReference { table } => Self::InvalidFromReference { table },
            // A column no relation in scope has. `42703`.
            SqlError::UnknownColumn { column, .. } => Self::UndefinedColumn { column },
            // Two typed operands with no comparison operator between them, or a
            // function call with incompatible argument types. `42883`.
            operator @ (SqlError::UndefinedOperator { .. }
            | SqlError::UndefinedFunctionSignature { .. }) => Self::UndefinedOperator {
                detail: operator.to_string(),
            },
            // A write attempted inside a read-only transaction. `25006`.
            SqlError::ReadOnlyTransaction { statement } => Self::ReadOnly {
                operation: statement,
            },
            retry @ SqlError::RetryableSchemaChanged { .. } => Self::RetryableRefusal {
                detail: retry.to_string(),
            },
            SqlError::ValidTimeWrite(fault) => Self::from_valid_time_write(fault),
            // Statement errors the caller must fix.
            plan @ (SqlError::Parse { .. }
            | SqlError::UnknownTable { .. }
            | SqlError::UndefinedFunction { .. }
            | SqlError::TextColumn { .. }
            | SqlError::AmbiguousColumn { .. }
            | SqlError::Arity { .. }
            | SqlError::InvalidLimitValue { .. }
            | SqlError::UnevaluableDefault { .. }
            | SqlError::SetvalInColumnDefault { .. }
            | SqlError::InvalidFunction { .. }
            | SqlError::InvalidWindowFrame { .. }
            | SqlError::MissingField { .. }
            | SqlError::InsertColumnArityMismatch { .. }
            | SqlError::PositionalKvInsertUnsupported { .. }
            | SqlError::KvImplicitKeyColumn { .. }
            | SqlError::InvalidIdentifier { .. }
            | SqlError::ReservedIdentifier { .. }
            | SqlError::InvalidRecursiveSetOp { .. }
            | SqlError::InvalidRecursiveSelfRef { .. }
            | SqlError::RecursiveColumnMismatch { .. }
            | SqlError::DuplicateRecursiveColumn { .. }
            | SqlError::RecursionDepthExceeded { .. }
            | SqlError::CollectionDeactivated { .. }
            | SqlError::WindowingError { .. }) => Self::Query(plan.to_string()),
        }
    }
}

impl LiteError {
    /// The class of a refused valid-time write, the class Origin gives it.
    fn from_valid_time_write(fault: nodedb_sql::valid_time::ValidTimeWriteError) -> Self {
        use nodedb_sql::valid_time::ValidTimeWriteError as Fault;
        let detail = fault.to_string();
        match fault {
            // A value of a kind that is not a time. `42804`.
            Fault::NotATime { collection, .. } => Self::TypeMismatch { collection, detail },
            Fault::ClauseNotATime { target, .. } => Self::TypeMismatch {
                collection: target,
                detail,
            },
            // A string that spells no instant. `22007`.
            Fault::BadTimeString { .. } | Fault::ClauseBadTimeString { .. } => {
                Self::InvalidDatetimeFormat { detail }
            }
            // Bounds that leave no instant inside the interval. `22000`.
            Fault::EmptyInterval { .. } | Fault::ClauseEmptyInterval { .. } => {
                Self::DataException { detail }
            }
            // A target or statement form that writes no valid time. `0A000`.
            Fault::UnsupportedTarget { .. } | Fault::TemporalClause { .. } => {
                Self::Unsupported { detail }
            }
            // A column the statement must not name, or a bound it must pair.
            Fault::SystemColumn { .. }
            | Fault::NotBitemporal { .. }
            | Fault::UntilWithoutFrom { .. }
            | Fault::ClauseUntilWithoutFrom { .. } => Self::BadRequest { detail },
            // A plan whose intervals do not line up with its rows.
            Fault::IntervalCountMismatch { .. } => Self::Query(detail),
        }
    }
}

#[cfg(test)]
mod tests {
    use nodedb_types::error::{ErrorCode, NodeDbError};

    use super::*;

    fn public(e: SqlError) -> NodeDbError {
        NodeDbError::from(LiteError::from(e))
    }

    #[test]
    fn a_text_element_in_a_vector_literal_is_a_type_mismatch() {
        let e = LiteError::from(SqlError::VectorElementNotNumeric {
            column: "embedding".into(),
            dim: 3,
            element: "text 'a'".into(),
        });
        assert!(matches!(e, LiteError::TypeMismatch { .. }), "{e:?}");
        assert_eq!(NodeDbError::from(e).code(), ErrorCode::TYPE_MISMATCH);
        let plain = public(SqlError::TypeMismatch { detail: "x".into() });
        assert_eq!(plain.code(), ErrorCode::TYPE_MISMATCH);
    }

    #[test]
    fn an_out_of_range_value_is_numeric_value_out_of_range() {
        for e in [
            SqlError::NumericLiteralOutOfRange {
                literal: "1e40".into(),
            },
            SqlError::ConstantOverflow { detail: "x".into() },
            SqlError::IntegerOutOfRange {
                column: "n".into(),
                value: i64::MAX,
                declared_type: "INTEGER",
            },
        ] {
            let mapped = public(e);
            assert_eq!(mapped.code(), ErrorCode::OVERFLOW);
            assert!(mapped.is_overflow(), "{mapped}");
        }
    }

    #[test]
    fn a_failed_constant_is_a_data_exception() {
        let mapped = public(SqlError::DataException { detail: "x".into() });
        assert_eq!(mapped.code(), ErrorCode::DATA_EXCEPTION);
    }

    #[test]
    fn a_bad_literal_or_math_domain_keeps_its_class() {
        let text = public(SqlError::InvalidTextRepresentation {
            type_name: "uuid",
            text: "x".into(),
        });
        assert_eq!(text.code(), ErrorCode::INVALID_TEXT_REPRESENTATION);
        let datetime = public(SqlError::InvalidDatetimeFormat {
            type_name: "timestamp",
            text: "x".into(),
        });
        assert_eq!(datetime.code(), ErrorCode::INVALID_DATETIME_FORMAT);
        let log = public(SqlError::MathDomain(
            nodedb_query::expr::MathDomain::LogOfZero,
        ));
        assert_eq!(log.code(), ErrorCode::INVALID_ARGUMENT_FOR_LOGARITHM);
        let sqrt = public(SqlError::MathDomain(
            nodedb_query::expr::MathDomain::SqrtOfNegative,
        ));
        assert_eq!(sqrt.code(), ErrorCode::INVALID_ARGUMENT_FOR_POWER_FUNCTION);
    }

    #[test]
    fn a_statement_error_is_a_plan_error() {
        for e in [
            SqlError::Parse { detail: "x".into() },
            SqlError::UndefinedFunction { name: "f".into() },
        ] {
            assert_eq!(public(e).code(), ErrorCode::PLAN_ERROR);
        }
        assert_eq!(
            NodeDbError::from(LiteError::Query("x".into())).code(),
            ErrorCode::PLAN_ERROR
        );
    }

    #[test]
    fn an_undefined_operator_is_undefined_function_with_its_message() {
        let mapped = public(SqlError::UndefinedOperator {
            op: "=",
            left: "integer",
            right: "boolean",
        });
        assert_eq!(mapped.code(), ErrorCode::UNDEFINED_FUNCTION);
        assert_eq!(
            mapped.message(),
            "operator does not exist: integer = boolean"
        );
    }

    #[test]
    fn a_from_reference_outside_its_item_is_an_undefined_table() {
        let mapped = public(SqlError::InvalidFromReference { table: "u".into() });
        assert_eq!(mapped.code(), ErrorCode::COLLECTION_NOT_FOUND);
        assert_eq!(
            mapped.message(),
            "invalid reference to FROM-clause entry for table \"u\""
        );
    }

    #[test]
    fn an_unknown_column_is_an_undefined_column() {
        let mapped = public(SqlError::UnknownColumn {
            table: "u".into(),
            column: "name".into(),
        });
        assert_eq!(mapped.code(), ErrorCode::UNDEFINED_COLUMN);
        assert_eq!(mapped.message(), "column \"name\" does not exist");
    }

    #[test]
    fn an_ungrouped_column_is_a_bad_request() {
        let mapped = public(SqlError::UngroupedColumn { column: "x".into() });
        assert_eq!(mapped.code(), ErrorCode::BAD_REQUEST);
        assert!(
            mapped.message().starts_with("column \"x\" must appear"),
            "{mapped}"
        );
    }

    #[test]
    fn an_aggregate_in_where_is_a_bad_request() {
        let mapped = public(SqlError::AggregateInClause { clause: "WHERE" });
        assert_eq!(mapped.code(), ErrorCode::BAD_REQUEST);
        assert_eq!(
            mapped.message(),
            "aggregate functions are not allowed in WHERE"
        );
    }

    #[test]
    fn a_non_boolean_clause_value_is_a_datatype_mismatch() {
        let mapped = public(SqlError::DatatypeMismatch {
            detail: "argument of WHERE must be type boolean, not type integer".into(),
        });
        assert_eq!(mapped.code(), ErrorCode::DATATYPE_MISMATCH);
        assert_eq!(
            mapped.message(),
            "argument of WHERE must be type boolean, not type integer"
        );
    }

    #[test]
    fn an_invalid_column_reference_is_a_bad_request_with_its_own_message() {
        let mapped = public(SqlError::InvalidColumnReference {
            detail: "ORDER BY position 2 is not in select list".into(),
            secondary: Some("a second line".into()),
        });
        assert_eq!(mapped.code(), ErrorCode::BAD_REQUEST);
        assert_eq!(
            mapped.message(),
            "ORDER BY position 2 is not in select list"
        );
    }

    #[test]
    fn a_refused_feature_is_not_enabled() {
        let e = LiteError::from(SqlError::FeatureNotSupported { detail: "x".into() });
        assert!(matches!(e, LiteError::Unsupported { .. }), "{e:?}");
        assert_eq!(NodeDbError::from(e).code(), ErrorCode::SQL_NOT_ENABLED);
    }

    #[test]
    fn an_absent_object_is_an_undefined_object() {
        let mapped = public(SqlError::UndefinedObject {
            kind: "sequence",
            name: "s".into(),
        });
        assert_eq!(mapped.code(), ErrorCode::UNDEFINED_OBJECT);
    }
}
