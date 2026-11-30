// SPDX-License-Identifier: Apache-2.0

//! Declaration-time validation gates for typeguard DDL.

use nodedb_query::expr_parse::parse_generated_expr;
use nodedb_sql::SqlError;
use nodedb_sql::planner::defaults::CompiledDefault;
use nodedb_types::TypeGuardFieldDef;

use crate::error::LiteError;
use crate::query::document_ops::field_rules::typeguard::{compile_check_expr, compile_type_expr};

/// Validate every typeguard field definition for `collection` (`crdt` refuses
/// `DEFAULT` and `VALUE`).
pub(super) fn validate_field_defs(
    collection: &str,
    defs: &[TypeGuardFieldDef],
    crdt: bool,
) -> Result<(), LiteError> {
    if defs.is_empty() {
        return Err(LiteError::BadRequest {
            detail: format!("CREATE TYPEGUARD ON '{collection}' requires at least one field"),
        });
    }
    for def in defs {
        validate_field_def(collection, def, crdt)?;
    }
    Ok(())
}

/// Validate one typeguard field definition against declaration rules.
pub(super) fn validate_field_def(
    collection: &str,
    def: &TypeGuardFieldDef,
    crdt: bool,
) -> Result<(), LiteError> {
    if def.field.trim().is_empty() {
        return Err(LiteError::BadRequest {
            detail: "typeguard field name cannot be empty".into(),
        });
    }
    compile_type_expr(&def.field, &def.type_expr)?;
    if let Some(check_text) = &def.check_expr {
        compile_check_expr(&def.field, check_text)?;
    }
    if def.default_expr.is_some() && def.value_expr.is_some() {
        return Err(LiteError::BadRequest {
            detail: format!(
                "field '{}' cannot specify both DEFAULT and VALUE",
                def.field
            ),
        });
    }
    if let Some(expr) = &def.default_expr {
        refuse_crdt_injection(collection, &def.field, "DEFAULT", crdt)?;
        validate_injection_expr(&def.field, "DEFAULT", expr)?;
    }
    if let Some(expr) = &def.value_expr {
        refuse_crdt_injection(collection, &def.field, "VALUE", crdt)?;
        validate_injection_expr(&def.field, "VALUE", expr)?;
    }
    Ok(())
}

fn refuse_crdt_injection(
    collection: &str,
    field: &str,
    clause: &str,
    crdt: bool,
) -> Result<(), LiteError> {
    if !crdt {
        return Ok(());
    }
    Err(LiteError::Unsupported {
        detail: format!(
            "collection '{collection}': typeguard {clause} on '{field}' is not supported on WITH (crdt=true) collections"
        ),
    })
}

fn validate_injection_expr(field: &str, clause: &str, expr: &str) -> Result<(), LiteError> {
    let compiled = CompiledDefault::declare(field, expr)
        .map_err(|error| map_default_declare_error(field, clause, error))?;
    if compiled.is_volatile() {
        return Err(LiteError::BadRequest {
            detail: format!(
                "typeguard {clause} for '{field}' cannot use volatile or generator expression '{expr}'"
            ),
        });
    }
    parse_generated_expr(expr).map_err(|error| LiteError::BadRequest {
        detail: format!("typeguard {clause} for '{field}' is invalid: {error}"),
    })?;
    Ok(())
}

fn map_default_declare_error(field: &str, clause: &str, error: SqlError) -> LiteError {
    let detail = format!("typeguard {clause} for '{field}' is invalid: {error}");
    match error {
        SqlError::UndefinedFunction { .. } | SqlError::UndefinedOperator { .. } => {
            LiteError::UndefinedOperator { detail }
        }
        _ => LiteError::BadRequest { detail },
    }
}
