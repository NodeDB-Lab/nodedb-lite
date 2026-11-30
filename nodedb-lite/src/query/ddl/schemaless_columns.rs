// SPDX-License-Identifier: Apache-2.0

//! DDL-time checks on the column list of a schemaless document collection.
//!
//! A schemaless collection stores each declared column as its raw type text.
//! The checks here refuse a declaration that no later write can honour, at
//! the `CREATE`, before anything is stored:
//!
//! - A `DECIMAL(p,s)` typmod out of range is `22023`. A malformed one is
//!   `42601`.
//! - A `DEFAULT` the server cannot evaluate, that reads a row column, or
//!   whose literal the declared type cannot hold, takes the class of its
//!   error: `42883`, `0A000`, `42804`, `22003` or `42601`.
//! - A `GENERATED ALWAYS AS (expr)` whose expression does not parse, or a
//!   set of generated columns that read each other in a cycle, is `42601`.
//! - A `GENERATED ALWAYS AS (expr)` on a `WITH (crdt=true)` collection is
//!   `0A000`.
//!
//! Every column passes the typmod check before any column passes the
//! `DEFAULT` check, because the `DEFAULT` check reads the declared type.

use nodedb_sql::SqlError;
use nodedb_sql::ddl_ast::collection_type::parse_column_type_str_full;
use nodedb_sql::planner::declared_type_coerce::coerce_write_literal;
use nodedb_sql::planner::defaults::{CompiledDefault, default_value_to_sql};
use nodedb_sql::types::ColumnInfo;
use nodedb_types::columnar::{ColumnDef, ColumnType, ColumnTypeParseError};

use crate::error::LiteError;
use crate::query::catalog_columns::{column_info_from_def, declared_column_info};
use crate::query::generated_columns::{GeneratedColumn, GeneratedColumns};

/// Refuse a schemaless column list that declares a bad typmod, a bad
/// `DEFAULT` or a bad `GENERATED` clause.
///
/// Each pair is a column name and its raw type text, modifiers included.
/// `crdt` is set for a `WITH (crdt=true)` collection, which takes no
/// generated column.
pub(super) fn check_schemaless_columns(
    columns: &[(String, String)],
    crdt: bool,
) -> Result<(), LiteError> {
    for (column, type_text) in columns {
        check_declared_typmod(column, type_text)?;
    }
    for (column, type_text) in columns {
        check_column_default(column, type_text)?;
    }
    let mut generated = Vec::new();
    for (column, type_text) in columns {
        if let Some(clause) = GeneratedColumn::from_type_text(column, type_text)? {
            if super::column_lex::contains_keyword_pair(type_text, "PRIMARY", "KEY") {
                return Err(LiteError::BadRequest {
                    detail: format!("generated column '{column}' cannot be PRIMARY KEY"),
                });
            }
            refuse_crdt_generated(crdt, column)?;
            generated.push(clause);
        }
    }
    GeneratedColumns::order(generated).map(|_| ())
}

/// Validate one added column `(column, type_text)` on a schemaless document
/// collection against its existing `fields` and `crdt` mode.
pub(super) fn check_schemaless_add_column(
    existing: &[(String, String)],
    column: &str,
    type_text: &str,
    crdt: bool,
) -> Result<(), LiteError> {
    check_declared_typmod(column, type_text)?;
    check_column_default(column, type_text)?;
    let generated_clause = GeneratedColumn::from_type_text(column, type_text)?;
    if generated_clause.is_none()
        && super::column_lex::find_keyword_outside(type_text, "GENERATED").is_some()
    {
        return Err(LiteError::BadRequest {
            detail: format!("malformed GENERATED clause in column '{column}'"),
        });
    }
    if let Some(clause) = generated_clause {
        if super::column_lex::find_keyword_outside(type_text, "DEFAULT").is_some() {
            return Err(LiteError::BadRequest {
                detail: format!("generated column '{column}' cannot have a DEFAULT value"),
            });
        }
        refuse_crdt_generated(crdt, column)?;
        let mut generated = Vec::new();
        for (existing_name, existing_type) in existing {
            if let Some(existing_clause) =
                GeneratedColumn::from_type_text(existing_name, existing_type)?
            {
                generated.push(existing_clause);
            }
        }
        generated.push(clause);
        GeneratedColumns::order(generated)?;
    }
    Ok(())
}

/// Refuse generated column `column` on a CRDT collection. Every replica
/// merges the collection's state on its own, so a value one replica
/// computes diverges from the replica that wrote the row. `0A000`.
pub(super) fn refuse_crdt_generated(crdt: bool, column: &str) -> Result<(), LiteError> {
    if !crdt {
        return Ok(());
    }
    Err(LiteError::Unsupported {
        detail: format!(
            "field '{column}': GENERATED ALWAYS AS is not supported on a CRDT collection; \
             its state is merged by every replica"
        ),
    })
}

/// Map a declared column-type parse failure onto its wire error class:
/// `22023` (`DATA_EXCEPTION`) for an out-of-range `DECIMAL` typmod and
/// `42601` (`BAD_REQUEST`) for every other invalid declaration.
pub(super) fn column_type_parse_error(column: &str, error: ColumnTypeParseError) -> LiteError {
    let detail = format!("column '{column}': {error}");
    match error {
        ColumnTypeParseError::InvalidDecimalTypmod(_) => LiteError::DataException { detail },
        _ => LiteError::BadRequest { detail },
    }
}

/// Refuse a `DECIMAL` or `NUMERIC` type text whose typmod is invalid.
///
/// Every other parse error passes: a schemaless column can name a type the
/// column-type parser does not know.
pub(super) fn check_declared_typmod(column: &str, type_text: &str) -> Result<(), LiteError> {
    let Err(error) = ColumnType::parse_declared_type(type_text) else {
        return Ok(());
    };
    match error {
        ColumnTypeParseError::InvalidDecimalTypmod(_)
        | ColumnTypeParseError::InvalidDecimalParams(_) => {
            Err(column_type_parse_error(column, error))
        }
        _ => Ok(()),
    }
}

/// Check `expr`, the `DEFAULT` expression declared on `column`, against `info`.
///
/// The expression is classified and parsed, never evaluated, so a
/// `DEFAULT nextval('s')` never advances its sequence here. A literal is
/// coerced and range-checked as an INSERT coerces the same literal. The
/// primary key keeps its literal as written, so its literal passes as is.
pub(super) fn check_column_default_expr(
    column: &str,
    info: &ColumnInfo,
    expr: &str,
) -> Result<(), LiteError> {
    let compiled =
        CompiledDefault::declare(column, expr).map_err(|error| default_error(column, error))?;
    if let Some(referenced) = compiled.referenced_columns().first() {
        return Err(LiteError::Unsupported {
            detail: format!(
                "DEFAULT for '{column}' reads column '{referenced}': a column DEFAULT has \
                 no row in scope, so it must be a constant expression"
            ),
        });
    }
    let Some(literal) = compiled.literal() else {
        return Ok(());
    };
    let value = default_value_to_sql(column, literal.clone())
        .map_err(|error| default_error(column, error))?;
    coerce_write_literal(info, value)
        .map(|_| ())
        .map_err(|error| default_error(column, error))
}

/// Check the `DEFAULT` expression on a typed [`ColumnDef`], if one is declared.
pub(super) fn check_typed_column_default(column: &ColumnDef) -> Result<(), LiteError> {
    let Some(expr) = column.default.as_deref() else {
        return Ok(());
    };
    let info = column_info_from_def(column);
    check_column_default_expr(&column.name, &info, expr)
}

/// Refuse the `DEFAULT` a type text declares when it cannot produce a value
/// the column holds.
pub(super) fn check_column_default(column: &str, type_text: &str) -> Result<(), LiteError> {
    let (_, primary_key, _, default) = parse_column_type_str_full(type_text);
    let Some(expr) = default else {
        return Ok(());
    };
    let mut info = declared_column_info(column, type_text);
    info.is_primary_key = primary_key;
    check_column_default_expr(column, &info, &expr)
}

/// The error a refused `DEFAULT` on `column` raises, in the class of its
/// cause.
fn default_error(column: &str, error: SqlError) -> LiteError {
    let detail = format!("DEFAULT for '{column}' is invalid: {error}");
    match error {
        SqlError::UndefinedFunction { .. } | SqlError::UndefinedOperator { .. } => {
            LiteError::UndefinedOperator { detail }
        }
        SqlError::TypeMismatch { .. }
        | SqlError::VectorElementNotNumeric { .. }
        | SqlError::DatatypeMismatch { .. } => LiteError::DatatypeMismatch { detail },
        SqlError::IntegerOutOfRange { .. }
        | SqlError::FloatOutOfRange { .. }
        | SqlError::DecimalOutOfRange { .. }
        | SqlError::ConstantOverflow { .. }
        | SqlError::NumericLiteralOutOfRange { .. } => LiteError::NumericValueOutOfRange { detail },
        SqlError::DivisionByZero | SqlError::DataException { .. } => {
            LiteError::DataException { detail }
        }
        SqlError::InvalidTextRepresentation { .. } => {
            LiteError::InvalidTextRepresentation { detail }
        }
        SqlError::InvalidDatetimeFormat { .. } => LiteError::InvalidDatetimeFormat { detail },
        SqlError::FeatureNotSupported { .. } | SqlError::SequencePerRowUnsupported { .. } => {
            LiteError::Unsupported { detail }
        }
        SqlError::RecursionDepthExceeded { .. } => LiteError::ProgramLimitExceeded { detail },
        SqlError::Parse { .. }
        | SqlError::Arity { .. }
        | SqlError::Unsupported { .. }
        | SqlError::UnevaluableDefault { .. }
        | SqlError::SetvalInColumnDefault { .. }
        | SqlError::InvalidFunction { .. }
        | SqlError::InvalidLimitValue { .. }
        | SqlError::InvalidIdentifier { .. }
        | SqlError::ReservedIdentifier { .. }
        | SqlError::MissingField { .. } => LiteError::BadRequest { detail },
        // A planner error a DEFAULT declaration does not raise keeps the
        // class every planner error of its kind has.
        other => LiteError::from(other),
    }
}

#[cfg(test)]
mod tests {
    use nodedb_types::error::{ErrorCode, NodeDbError};

    use super::*;

    fn declared(name: &str, type_text: &str) -> Vec<(String, String)> {
        vec![(name.to_string(), type_text.to_string())]
    }

    fn refusal(name: &str, type_text: &str) -> NodeDbError {
        NodeDbError::from(
            check_schemaless_columns(&declared(name, type_text), false).expect_err(type_text),
        )
    }

    #[test]
    fn valid_declarations_pass() {
        let columns: Vec<(String, String)> = [
            ("id", "TEXT PRIMARY KEY"),
            ("d", "DECIMAL(10,2)"),
            ("n", "INT DEFAULT 5"),
            ("nn", "INT NOT NULL"),
            ("u", "TEXT DEFAULT UUID_V7"),
            ("s", "INT DEFAULT nextval('s')"),
            ("g", "INT GENERATED ALWAYS AS (n * 2)"),
            ("v", "any"),
            ("c", "my_custom_type"),
        ]
        .iter()
        .map(|(name, type_text)| (name.to_string(), type_text.to_string()))
        .collect();
        check_schemaless_columns(&columns, false).expect("every declaration is valid");
    }

    #[test]
    fn a_generated_cycle_is_a_bad_request() {
        let columns: Vec<(String, String)> = [
            ("a", "INT GENERATED ALWAYS AS (b + 1)"),
            ("b", "INT GENERATED ALWAYS AS (a + 1)"),
        ]
        .iter()
        .map(|(name, type_text)| (name.to_string(), type_text.to_string()))
        .collect();
        let error =
            NodeDbError::from(check_schemaless_columns(&columns, false).expect_err("cycle"));
        assert_eq!(error.code(), ErrorCode::BAD_REQUEST);
    }

    #[test]
    fn a_generated_field_on_a_crdt_collection_is_unsupported() {
        let error = NodeDbError::from(
            check_schemaless_columns(
                &declared("tax", "FLOAT GENERATED ALWAYS AS (p * 0.1)"),
                true,
            )
            .expect_err("crdt"),
        );
        assert_eq!(error.code(), ErrorCode::SQL_NOT_ENABLED);
        assert_eq!(
            error.message(),
            "field 'tax': GENERATED ALWAYS AS is not supported on a CRDT collection; its state \
             is merged by every replica"
        );
        check_schemaless_columns(&declared("p", "FLOAT"), true)
            .expect("a plain field on a CRDT collection is accepted");
    }

    #[test]
    fn an_out_of_range_typmod_is_a_data_exception() {
        for type_text in ["DECIMAL(1001,0)", "NUMERIC(5,6)", "DECIMAL(29,0) NOT NULL"] {
            let error = refusal("v", type_text);
            assert_eq!(error.code(), ErrorCode::DATA_EXCEPTION, "{type_text}");
            assert!(error.message().contains("'v'"), "{}", error.message());
        }
    }

    #[test]
    fn a_malformed_typmod_is_a_bad_request() {
        for type_text in ["DECIMAL(a,2)", "NUMERIC(5,2,1)"] {
            assert_eq!(
                refusal("v", type_text).code(),
                ErrorCode::BAD_REQUEST,
                "{type_text}"
            );
        }
    }

    #[test]
    fn a_generated_clause_that_does_not_parse_is_a_bad_request() {
        assert_eq!(
            refusal("g", "INT GENERATED ALWAYS AS (n +)").code(),
            ErrorCode::BAD_REQUEST
        );
    }

    #[test]
    fn a_default_the_column_cannot_hold_is_refused() {
        let error = refusal("s", "SMALLINT DEFAULT 999999");
        assert!(error.is_overflow(), "{error}");
        assert!(error.message().contains("'s'"), "{}", error.message());
        assert_eq!(
            refusal("at", "TIMESTAMP DEFAULT 'not a date'").code(),
            ErrorCode::DATATYPE_MISMATCH
        );
    }

    #[test]
    fn a_default_naming_an_unknown_function_is_undefined_function() {
        assert_eq!(
            refusal("a", "TEXT DEFAULT no_such_fn('x')").code(),
            ErrorCode::UNDEFINED_FUNCTION
        );
    }

    #[test]
    fn a_default_reading_a_column_is_unsupported() {
        let error = refusal("lowered", "TEXT DEFAULT LOWER(status)");
        assert_eq!(error.code(), ErrorCode::SQL_NOT_ENABLED);
        assert!(error.message().contains("'status'"), "{}", error.message());
    }

    #[test]
    fn the_key_default_keeps_its_literal() {
        check_schemaless_columns(&declared("id", "INT PRIMARY KEY DEFAULT 'k'"), false)
            .expect("the key literal is not re-typed");
    }

    #[test]
    fn a_generated_column_cannot_be_primary_key() {
        for type_text in [
            "INT PRIMARY KEY GENERATED ALWAYS AS (n * 2)",
            "INT GENERATED ALWAYS AS (n * 2) PRIMARY KEY",
        ] {
            let error = refusal("g", type_text);
            assert_eq!(error.code(), ErrorCode::BAD_REQUEST, "{type_text}");
            assert!(error.message().contains("PRIMARY KEY"), "{error}");
        }
    }
}
