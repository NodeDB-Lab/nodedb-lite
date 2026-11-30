// SPDX-License-Identifier: Apache-2.0
use std::collections::HashSet;

use nodedb_query::expr_parse::parse_generated_expr;
use nodedb_sql::parser::type_expr::{SimpleType, TypeExpr};
use nodedb_types::TypeGuardFieldDef;
use nodedb_types::columnar::{ColumnDef, ColumnType, StrictSchema};
use nodedb_types::value::Value;

use crate::error::LiteError;
use crate::query::ddl::parser::{parse_columns, parse_strict_create_sql, strict_schema};
use crate::query::document_ops::field_rules::typeguard::{compile_type_expr, lookup_dot_path};
use crate::query::generated_columns::GeneratedColumns;

/// The error a conversion returns after rolling back: a storage-class
/// failure keeps its type, anything else is the row not fitting the target.
pub(super) fn conversion_refused(source: &str, target: &str, row: &str, e: LiteError) -> LiteError {
    match e {
        LiteError::Storage { .. } | LiteError::Corrupted { .. } | LiteError::LockPoisoned => e,
        other => LiteError::BadRequest {
            detail: format!(
                "CONVERT COLLECTION '{source}' TO {target} stopped at row '{row}' and was \
                 rolled back: {other}"
            ),
        },
    }
}

/// Parse CONVERT [COLLECTION] <name> TO <mode> [(<col_defs>)]
pub(super) fn parse_convert_sql(
    sql: &str,
    target_mode: &str,
) -> Result<(String, StrictSchema), LiteError> {
    let (source_name, explicit) = parse_convert_with_optional_schema(sql, &[target_mode])?;
    Ok((source_name, explicit.unwrap_or_else(default_convert_schema)))
}

/// Parse CONVERT [COLLECTION] <name> TO strict|document_strict [(<col_defs>)],
/// leaving omitted column lists as `None` so callers can derive from typeguards.
pub(super) fn parse_convert_strict_sql(
    sql: &str,
) -> Result<(String, Option<StrictSchema>), LiteError> {
    parse_convert_with_optional_schema(sql, &["strict", "document_strict"])
}

fn parse_convert_with_optional_schema(
    sql: &str,
    accepted_modes: &[&str],
) -> Result<(String, Option<StrictSchema>), LiteError> {
    let clean = sql.trim().trim_end_matches(';').trim();
    let parts: Vec<&str> = clean.split_whitespace().collect();
    let name_idx = if parts
        .get(1)
        .is_some_and(|p| p.eq_ignore_ascii_case("COLLECTION"))
    {
        2
    } else {
        1
    };
    let raw_name = parts
        .get(name_idx)
        .ok_or(LiteError::Query("expected collection name".into()))?;
    let source_name = raw_name
        .split('(')
        .next()
        .unwrap_or(raw_name)
        .trim_matches('"')
        .to_lowercase();
    if source_name.is_empty() || source_name.eq_ignore_ascii_case("TO") {
        return Err(LiteError::Query("expected collection name".into()));
    }

    // Validate that the SQL TO clause matches one of the accepted target modes.
    if let Some(to_idx) = parts.iter().position(|p| p.eq_ignore_ascii_case("TO"))
        && let Some(raw_mode) = parts.get(to_idx + 1)
    {
        let mode = raw_mode.split('(').next().unwrap_or(raw_mode);
        if !accepted_modes
            .iter()
            .any(|expected| mode.eq_ignore_ascii_case(expected))
        {
            return Err(LiteError::Query(format!(
                "expected CONVERT TO {}, got '{mode}'",
                accepted_modes[0]
            )));
        }
    }

    if clean.contains('(') {
        let schema = if name_idx == 2 {
            parse_strict_create_sql(clean)?.1
        } else {
            strict_schema(parse_columns(clean)?, false)?
        };
        Ok((source_name, Some(schema)))
    } else {
        Ok((source_name, None))
    }
}

/// Build a [`StrictSchema`] from persisted collection typeguards, carrying
/// `DEFAULT` and `VALUE` expressions as generated columns.
pub(super) fn schema_from_type_guards(
    guards: &[TypeGuardFieldDef],
) -> Result<StrictSchema, LiteError> {
    let mut columns = Vec::with_capacity(guards.len() + 1);
    let mut has_pk = false;
    for guard in guards {
        let parsed_type = compile_type_expr(&guard.field, &guard.type_expr)?;
        let col_type = column_type_from_type_expr(&parsed_type);
        let is_id_pk = guard.field.eq_ignore_ascii_case("id");
        let base = if guard.required || is_id_pk {
            ColumnDef::required(&guard.field, col_type)
        } else {
            ColumnDef::nullable(&guard.field, col_type)
        };
        let mut col = base.with_declared_width(&guard.type_expr);
        if is_id_pk {
            col = col.with_primary_key();
            has_pk = true;
        }
        if !col.primary_key
            && let Some(expr_str) = guard
                .value_expr
                .as_deref()
                .or(guard.default_expr.as_deref())
        {
            let (expr, deps) =
                parse_generated_expr(expr_str).map_err(|error| LiteError::BadRequest {
                    detail: format!(
                        "field '{}': invalid generated expression: {error}",
                        guard.field
                    ),
                })?;
            let expr_json = sonic_rs::to_string(&expr).map_err(|error| LiteError::Internal {
                detail: format!(
                    "serialize generated expression for '{}': {error}",
                    guard.field
                ),
            })?;
            col.generated_expr = Some(expr_json);
            col.generated_deps = deps;
        } else if col.primary_key
            && let Some(default_str) = &guard.default_expr
        {
            col = col.with_default(default_str.clone());
        }
        columns.push(col);
    }

    if !has_pk {
        columns.insert(
            0,
            ColumnDef::required("id", ColumnType::String).with_primary_key(),
        );
    }

    // Ensure every generated dependency column exists in the strict schema.
    let existing: HashSet<&str> = columns.iter().map(|c| c.name.as_str()).collect();
    let mut missing_deps: Vec<String> = Vec::new();
    for col in &columns {
        for dep in &col.generated_deps {
            if !existing.contains(dep.as_str()) && !missing_deps.iter().any(|d| d == dep) {
                missing_deps.push(dep.clone());
            }
        }
    }
    for dep in missing_deps {
        columns.push(ColumnDef::nullable(dep, ColumnType::Json));
    }

    let schema = StrictSchema::new(columns)?;
    GeneratedColumns::from_columns(&schema.columns)?;
    Ok(schema)
}

fn column_type_from_type_expr(expr: &TypeExpr) -> ColumnType {
    match expr {
        TypeExpr::Null => ColumnType::Json,
        TypeExpr::Simple(simple) => column_type_from_simple(simple),
        TypeExpr::TypedArray(_) => ColumnType::Array,
        TypeExpr::TypedSet(_) => ColumnType::Set,
        TypeExpr::Union(variants) => {
            let mut non_null = variants
                .iter()
                .filter(|variant| !matches!(variant, TypeExpr::Null));
            match (non_null.next(), non_null.next()) {
                (Some(single), None) => column_type_from_type_expr(single),
                _ => ColumnType::Json,
            }
        }
    }
}

fn column_type_from_simple(simple: &SimpleType) -> ColumnType {
    match simple {
        SimpleType::Int => ColumnType::Int64,
        SimpleType::Float => ColumnType::Float64,
        SimpleType::String => ColumnType::String,
        SimpleType::Bool => ColumnType::Bool,
        SimpleType::Bytes => ColumnType::Bytes,
        SimpleType::Timestamp => ColumnType::Timestamp,
        SimpleType::Timestamptz => ColumnType::Timestamptz,
        SimpleType::SystemTimestamp => ColumnType::SystemTimestamp,
        SimpleType::Decimal(typmod) => ColumnType::Decimal(*typmod),
        SimpleType::Uuid => ColumnType::Uuid,
        SimpleType::Ulid => ColumnType::Ulid,
        SimpleType::Geometry => ColumnType::Geometry,
        SimpleType::Duration => ColumnType::Duration,
        SimpleType::Array => ColumnType::Array,
        SimpleType::Object | SimpleType::Json => ColumnType::Json,
        SimpleType::Set => ColumnType::Set,
        SimpleType::Regex => ColumnType::Regex,
        SimpleType::Range => ColumnType::Range,
        SimpleType::Record => ColumnType::Record,
        SimpleType::Vector(dim) => ColumnType::Vector(*dim),
        SimpleType::SparseVector => ColumnType::SparseVector,
    }
}

/// Target schema when a CONVERT names no columns: a text `id` key plus a
/// text `data` column.
pub(in crate::query) fn default_convert_schema() -> StrictSchema {
    StrictSchema {
        columns: vec![
            ColumnDef::required("id", ColumnType::String).with_primary_key(),
            ColumnDef::nullable("data", ColumnType::String),
        ],
        version: 1,
        dropped_columns: Vec::new(),
        bitemporal: false,
    }
}

/// Convert a Document's fields to a Vec<Value> matching the target schema.
pub(super) fn document_to_row(
    fields: &std::collections::HashMap<String, Value>,
    target_columns: &[ColumnDef],
) -> Vec<Value> {
    document_to_row_with_id(None, fields, target_columns)
}

/// Convert a Document (with optional fallback `doc_id` for `id` PK) to a Vec<Value>.
pub(super) fn document_to_row_with_id(
    doc_id: Option<&str>,
    fields: &std::collections::HashMap<String, Value>,
    target_columns: &[ColumnDef],
) -> Vec<Value> {
    target_columns
        .iter()
        .map(|col| {
            if let Some(val) = lookup_dot_path(fields, &col.name) {
                return val.clone();
            }
            if col.primary_key
                && col.name.eq_ignore_ascii_case("id")
                && let Some(id) = doc_id
            {
                return Value::String(id.to_owned());
            }
            Value::Null
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_convert_with_schema() {
        let sql = "CONVERT COLLECTION users TO strict (id BIGINT NOT NULL PRIMARY KEY, name TEXT)";
        let (name, schema) = parse_convert_sql(sql, "strict").expect("parse");
        assert_eq!(name, "users");
        assert_eq!(schema.columns.len(), 2);
    }

    #[test]
    fn parse_convert_without_schema() {
        let sql = "CONVERT COLLECTION users TO document";
        let (name, _schema) = parse_convert_sql(sql, "document").expect("parse");
        assert_eq!(name, "users");
    }

    #[test]
    fn document_to_row_maps_fields() {
        let mut fields = std::collections::HashMap::new();
        fields.insert("name".into(), Value::String("Alice".into()));
        fields.insert("age".into(), Value::Integer(30));

        let columns = vec![
            ColumnDef::required("name", ColumnType::String),
            ColumnDef::nullable("age", ColumnType::Int64),
            ColumnDef::nullable("email", ColumnType::String),
        ];

        let row = document_to_row(&fields, &columns);
        assert_eq!(row.len(), 3);
        assert_eq!(row[0], Value::String("Alice".into()));
        assert_eq!(row[1], Value::Integer(30));
        assert_eq!(row[2], Value::Null); // email not in doc.
    }
}
