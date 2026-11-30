//! SQL parser helpers for DDL statements.
//!
//! Parses `CREATE COLLECTION` and column definition syntax into typed schema objects.

use nodedb_types::value::Value;

use crate::error::LiteError;

use super::column_lex::{
    contains_keyword_pair, find_any_keyword_outside, find_generated_span, find_keyword_outside,
    parse_default_expr, validate_generated_trailing, walk_outside_quotes,
};

/// Parse `CREATE COLLECTION <name> (<col_defs>) WITH storage = 'strict'`.
///
/// Column definitions: `name TYPE [NOT NULL] [PRIMARY KEY] [DEFAULT expr], ...`
pub(crate) fn parse_strict_create_sql(
    sql: &str,
) -> Result<(String, nodedb_types::columnar::StrictSchema), LiteError> {
    let (name, columns) = parse_create_columns(sql)?;
    Ok((name, strict_schema(columns, false)?))
}

pub(super) fn parse_strict_schema(
    sql: &str,
    bitemporal: bool,
) -> Result<nodedb_types::columnar::StrictSchema, LiteError> {
    strict_schema(parse_columns(sql)?, bitemporal)
}

fn strict_schema(
    mut columns: Vec<nodedb_types::columnar::ColumnDef>,
    bitemporal: bool,
) -> Result<nodedb_types::columnar::StrictSchema, LiteError> {
    use nodedb_types::columnar::{ColumnDef, ColumnType, StrictSchema};

    if !columns.iter().any(|column| column.primary_key) {
        columns.insert(
            0,
            ColumnDef::required("_rowid", ColumnType::Int64).with_primary_key(),
        );
    }
    let schema = if bitemporal {
        StrictSchema::new_bitemporal(columns)
    } else {
        StrictSchema::new(columns)
    }
    .map_err(|error| LiteError::Query(error.to_string()))?;
    crate::query::generated_columns::GeneratedColumns::from_columns(&schema.columns)?;
    Ok(schema)
}

fn parse_create_columns(
    sql: &str,
) -> Result<(String, Vec<nodedb_types::columnar::ColumnDef>), LiteError> {
    // Extract collection name: word after "CREATE COLLECTION".
    let upper = sql.to_uppercase();
    let after_create = sql
        .get(
            upper
                .find("COLLECTION")
                .ok_or(LiteError::Query("expected COLLECTION keyword".into()))?
                + 10..,
        )
        .ok_or(LiteError::Query("unexpected end of SQL".into()))?
        .trim();

    let name_end = after_create
        .find(|c: char| c == '(' || c.is_whitespace())
        .unwrap_or(after_create.len());
    let name = after_create[..name_end].trim().to_lowercase();

    if name.is_empty() {
        return Err(LiteError::Query("missing collection name".into()));
    }

    Ok((name, parse_columns(sql)?))
}

pub(super) fn parse_columns(
    sql: &str,
) -> Result<Vec<nodedb_types::columnar::ColumnDef>, LiteError> {
    // Extract column definitions between parentheses outside single-quoted literals.
    let paren_start = walk_outside_quotes(sql, |i, b, _| {
        if b == b'(' {
            std::ops::ControlFlow::Break(i)
        } else {
            std::ops::ControlFlow::Continue(())
        }
    })
    .ok_or_else(|| LiteError::Query("expected column definitions in parentheses".into()))?;

    // Find the matching closing paren (handle nested parens and '...' literals with '' escapes).
    let rel_end = walk_outside_quotes(&sql[paren_start..], |i, b, depth| {
        if b == b')' && *depth == 1 {
            std::ops::ControlFlow::Break(i)
        } else {
            std::ops::ControlFlow::Continue(())
        }
    })
    .ok_or_else(|| LiteError::Query("unmatched parenthesis".into()))?;
    let paren_end = paren_start + rel_end;

    let col_defs_str = &sql[paren_start + 1..paren_end];

    // Split by comma, respecting parentheses and single-quoted string literals.
    let col_parts = split_top_level_commas(col_defs_str);

    let mut columns = Vec::new();
    for part in &col_parts {
        let col = parse_column_def(part.trim())?;
        columns.push(col);
    }

    if columns.is_empty() {
        return Err(LiteError::Query("at least one column required".into()));
    }

    Ok(columns)
}

/// Split a string by commas at the top level (outside parentheses and single-quoted literals).
pub(crate) fn split_top_level_commas(s: &str) -> Vec<&str> {
    let mut parts = Vec::new();
    let mut start = 0usize;
    walk_outside_quotes(s, |i, b, depth| {
        if b == b',' && *depth == 0 {
            parts.push(&s[start..i]);
            start = i + 1;
        }
        std::ops::ControlFlow::Continue(())
    });
    if start < s.len() {
        parts.push(&s[start..]);
    }
    parts
}

/// Parse a single column definition:
/// `name TYPE [NOT NULL] [PRIMARY KEY] [DEFAULT expr] [GENERATED [ALWAYS] AS (expr) [STORED | VIRTUAL]]`
pub(crate) fn parse_column_def(s: &str) -> Result<nodedb_types::columnar::ColumnDef, LiteError> {
    use nodedb_types::columnar::{ColumnDef, ColumnType};
    use std::borrow::Cow;

    let trimmed = s.trim();
    let Some(first_ws) = trimmed.find(char::is_whitespace) else {
        return Err(LiteError::Query(format!(
            "column definition requires at least name and type, got: '{s}'"
        )));
    };
    let name = trimmed[..first_ws].to_lowercase();
    let after_name = trimmed[first_ws..].trim_start();
    if after_name.is_empty() {
        return Err(LiteError::Query(format!(
            "column definition requires at least name and type, got: '{s}'"
        )));
    }

    // Find the type — may span multiple tokens for VECTOR(dim) or DOUBLE PRECISION.
    let type_end = find_keyword_start(after_name);
    let type_str = after_name[..type_end]
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ");

    let column_type: ColumnType =
        type_str
            .parse()
            .map_err(|e: nodedb_types::columnar::ColumnTypeParseError| {
                LiteError::Query(e.to_string())
            })?;

    let suffix = after_name[type_end..].trim_start();
    let (generated_clause, stripped) =
        if let Some(gen_pos) = find_keyword_outside(suffix, "GENERATED") {
            let gen_tail = &suffix[gen_pos..];
            let clause = nodedb_sql::ddl_ast::collection_type::parse_generated_clause(gen_tail)
                .map_err(|e| LiteError::Query(e.to_string()))?
                .ok_or_else(|| {
                    LiteError::Query(format!("malformed GENERATED clause in column '{name}'"))
                })?;
            let span_len = find_generated_span(gen_tail)?;
            let before = &suffix[..gen_pos];
            if find_any_keyword_outside(before, &["STORED", "VIRTUAL"]).is_some() {
                return Err(LiteError::Query(format!(
                    "STORED/VIRTUAL must follow the GENERATED expression in column '{name}'"
                )));
            }
            let trailing = gen_tail[span_len..].trim();
            validate_generated_trailing(trailing)?;
            (Some(clause), Cow::Owned(format!("{before} {trailing}")))
        } else {
            if find_any_keyword_outside(suffix, &["STORED", "VIRTUAL"]).is_some() {
                return Err(LiteError::Query(format!(
                    "STORED/VIRTUAL requires a GENERATED clause in column '{name}'"
                )));
            }
            (None, Cow::Borrowed(suffix))
        };

    let is_not_null = contains_keyword_pair(&stripped, "NOT", "NULL");
    let is_pk = contains_keyword_pair(&stripped, "PRIMARY", "KEY");
    let has_default = find_keyword_outside(&stripped, "DEFAULT").is_some();
    let default = parse_default_expr(&stripped, find_keyword_start);

    if let Some(clause) = generated_clause {
        if is_pk {
            return Err(LiteError::Query(format!(
                "generated column '{name}' cannot be PRIMARY KEY"
            )));
        }
        if has_default {
            return Err(LiteError::Query(format!(
                "generated column '{name}' cannot have a DEFAULT value"
            )));
        }
        let mut col = ColumnDef::nullable(name, column_type).with_declared_width(&type_str);
        col.generated_expr = Some(clause.expr_json);
        col.generated_deps = clause.deps;
        return Ok(col);
    }

    let nullable = !is_not_null && !is_pk;
    let base = if nullable {
        ColumnDef::nullable(name, column_type)
    } else {
        ColumnDef::required(name, column_type)
    };
    let mut col = base.with_declared_width(&type_str);

    if is_pk {
        col = col.with_primary_key();
    }
    if let Some(d) = default {
        col = col.with_default(d);
    }

    Ok(col)
}

/// Find the start position of the first SQL keyword in a column definition suffix.
/// Matches at word boundaries outside single-quoted literals and parentheses.
pub(crate) fn find_keyword_start(s: &str) -> usize {
    find_any_keyword_outside(
        s,
        &[
            "NOT",
            "NULL",
            "PRIMARY",
            "DEFAULT",
            "GENERATED",
            "STORED",
            "VIRTUAL",
        ],
    )
    .unwrap_or(s.len())
}

/// Build a DESCRIBE result for a strict collection.
pub(crate) fn describe_strict_collection(
    name: &str,
    schema: &nodedb_types::columnar::StrictSchema,
) -> nodedb_types::result::QueryResult {
    use nodedb_types::columnar::SchemaOps;

    let mut rows = Vec::with_capacity(schema.len() + 2);

    // Collection name and storage mode info.
    rows.push(vec![
        Value::String("__collection".into()),
        Value::String(name.to_string()),
        Value::String(String::new()),
        Value::String(String::new()),
        Value::String(String::new()),
    ]);
    rows.push(vec![
        Value::String("__storage".into()),
        Value::String("document".into()),
        Value::String("strict".into()),
        Value::String(String::new()),
        Value::String(format!("v{}", schema.version)),
    ]);

    for col in &schema.columns {
        rows.push(vec![
            Value::String(col.name.clone()),
            Value::String(col.column_type.to_string()),
            Value::String(if col.nullable { "YES" } else { "NO" }.into()),
            Value::String(if col.primary_key { "YES" } else { "NO" }.into()),
            Value::String(col.default.clone().unwrap_or_default()),
        ]);
    }

    nodedb_types::result::QueryResult {
        columns: vec![
            "field".into(),
            "type".into(),
            "nullable".into(),
            "primary_key".into(),
            "default".into(),
        ],
        rows,
        rows_affected: 0,
        command: None,
    }
}
