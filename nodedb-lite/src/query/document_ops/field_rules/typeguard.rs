// SPDX-License-Identifier: Apache-2.0

//! Typeguard compilation, `DEFAULT`/`VALUE` injection, and write-time checks
//! for schemaless document collections.

use std::borrow::Cow;
use std::collections::HashMap;

use nodedb_crs::CrsContext;
use nodedb_query::expr::SqlExpr;
use nodedb_query::expr::eval::RowLookup;
use nodedb_query::expr_parse::parse_generated_expr;
use nodedb_sql::parser::type_expr::{TypeExpr, parse_type_expr, value_matches_type};
use nodedb_types::{TypeGuardFieldDef, Value};

use crate::error::LiteError;

use super::apply::FieldScope;

/// A compiled typeguard rule for one field (top-level or dot-path).
#[derive(Debug, Clone)]
pub(crate) struct CompiledTypeGuard {
    pub(crate) field: String,
    pub(crate) path: Vec<String>,
    pub(crate) type_expr_text: String,
    pub(crate) type_expr: TypeExpr,
    pub(crate) required: bool,
    pub(crate) check_text: Option<String>,
    pub(crate) check_expr: Option<SqlExpr>,
    pub(crate) default_expr: Option<SqlExpr>,
    pub(crate) value_expr: Option<SqlExpr>,
}

/// Compile every [`TypeGuardFieldDef`] in metadata order.
pub(crate) fn compile_type_guards(
    defs: &[TypeGuardFieldDef],
) -> Result<Vec<CompiledTypeGuard>, LiteError> {
    defs.iter().map(compile_one).collect()
}

/// Compile a type expression string into a [`TypeExpr`].
pub(crate) fn compile_type_expr(field: &str, expr_text: &str) -> Result<TypeExpr, LiteError> {
    parse_type_expr(expr_text).map_err(|error| LiteError::BadRequest {
        detail: format!("field '{field}': invalid type expression '{expr_text}': {error}"),
    })
}

/// Compile a `CHECK` expression string into a row-evaluable [`SqlExpr`].
pub(crate) fn compile_check_expr(field: &str, expr_text: &str) -> Result<SqlExpr, LiteError> {
    if expr_text.trim().is_empty() {
        return Err(LiteError::BadRequest {
            detail: format!("field '{field}': CHECK expression cannot be empty"),
        });
    }
    let parsed =
        nodedb_sql::parse_expr_string(expr_text).map_err(|error| LiteError::BadRequest {
            detail: format!("field '{field}': invalid CHECK expression '{expr_text}': {error}"),
        })?;
    crate::query::expr_convert::convert_sql_expr_qualified(&parsed, &|col| Ok(col.to_string()))
        .map_err(|error| LiteError::BadRequest {
            detail: format!("field '{field}': invalid CHECK expression '{expr_text}': {error}"),
        })
}

fn compile_one(def: &TypeGuardFieldDef) -> Result<CompiledTypeGuard, LiteError> {
    let type_expr = compile_type_expr(&def.field, &def.type_expr)?;
    let check_expr = def
        .check_expr
        .as_deref()
        .map(|text| compile_check_expr(&def.field, text))
        .transpose()?;
    let default_expr = def
        .default_expr
        .as_deref()
        .map(|text| compile_injection_expr(&def.field, "DEFAULT", text))
        .transpose()?;
    let value_expr = def
        .value_expr
        .as_deref()
        .map(|text| compile_injection_expr(&def.field, "VALUE", text))
        .transpose()?;
    let path: Vec<String> = def.field.split('.').map(str::to_owned).collect();
    Ok(CompiledTypeGuard {
        field: def.field.clone(),
        path,
        type_expr_text: def.type_expr.clone(),
        type_expr,
        required: def.required,
        check_text: def.check_expr.clone(),
        check_expr,
        default_expr,
        value_expr,
    })
}

fn compile_injection_expr(field: &str, clause: &str, text: &str) -> Result<SqlExpr, LiteError> {
    let (expr, _deps) = parse_generated_expr(text).map_err(|error| LiteError::BadRequest {
        detail: format!("field '{field}': invalid {clause} expression '{text}': {error}"),
    })?;
    Ok(expr)
}

/// Build the merged row view combining `prior` with overriding `fields`.
pub(crate) fn build_merged_view(
    prior: Option<&HashMap<String, Value>>,
    fields: &HashMap<String, Value>,
) -> HashMap<String, Value> {
    match prior {
        Some(base) => {
            let mut merged = base.clone();
            merged.extend(fields.iter().map(|(k, v)| (k.clone(), v.clone())));
            merged
        }
        None => fields.clone(),
    }
}

/// Inject `VALUE` (always overwriting) and `DEFAULT` (filling absent or
/// `Value::Null`) expressions across `guards`.
///
/// Returns the merged row view and the names of injected fields.
pub(crate) fn inject_type_guards(
    collection: &str,
    guards: &[CompiledTypeGuard],
    prior: Option<&HashMap<String, Value>>,
    fields: &mut Cow<'_, HashMap<String, Value>>,
    crs: &CrsContext<'_>,
) -> Result<(HashMap<String, Value>, Vec<String>), LiteError> {
    let mut merged = build_merged_view(prior, fields);
    let mut injected = Vec::new();
    for guard in guards {
        let evaluated = if let Some(expr) = &guard.value_expr {
            Some(expr.eval_borrowed(&NestedRowLookup(&merged), crs)?)
        } else if let Some(expr) = &guard.default_expr {
            if matches!(lookup_path(&merged, &guard.path), None | Some(Value::Null)) {
                Some(expr.eval_borrowed(&NestedRowLookup(&merged), crs)?)
            } else {
                None
            }
        } else {
            None
        };
        let Some(value) = evaluated else {
            continue;
        };
        write_path(
            collection,
            &guard.field,
            &guard.path,
            prior,
            fields.to_mut(),
            value.clone(),
        )?;
        write_path_on_map(collection, &guard.field, &guard.path, &mut merged, value)?;
        injected.push(guard.field.clone());
    }
    Ok((merged, injected))
}

/// Enforce `REQUIRED`, type expressions, and `CHECK` predicates on `guards`.
pub(crate) fn check_type_guards(
    collection: &str,
    guards: &[CompiledTypeGuard],
    merged: &HashMap<String, Value>,
    scope: FieldScope<'_>,
    injected: &[String],
    computed: &[String],
    crs: &CrsContext<'_>,
) -> Result<(), LiteError> {
    for guard in guards {
        let in_scope = match scope {
            FieldScope::Document => true,
            FieldScope::Assigned(assigned) => {
                is_guard_touched(&guard.field, assigned, injected, computed)
            }
        };
        check_one_guard(collection, guard, merged, in_scope, crs)?;
    }
    Ok(())
}

/// Validate a stored document in full against `guards` (used by `VALIDATE TYPEGUARD`).
pub(crate) fn validate_stored_document(
    collection: &str,
    guards: &[CompiledTypeGuard],
    doc: &HashMap<String, Value>,
    crs: &CrsContext<'_>,
) -> Vec<(String, String)> {
    let mut violations = Vec::new();
    for guard in guards {
        if let Err(error) = check_one_guard(collection, guard, doc, true, crs) {
            let detail = match error {
                LiteError::TypeGuardViolation { detail, .. } => detail,
                other => other.to_string(),
            };
            violations.push((guard.field.clone(), detail));
        }
    }
    violations
}

fn check_one_guard(
    collection: &str,
    guard: &CompiledTypeGuard,
    row: &HashMap<String, Value>,
    check_required_and_type: bool,
    crs: &CrsContext<'_>,
) -> Result<(), LiteError> {
    let current = lookup_path(row, &guard.path);
    if check_required_and_type {
        if guard.required && matches!(current, None | Some(Value::Null)) {
            return Err(LiteError::TypeGuardViolation {
                collection: collection.to_owned(),
                detail: format!("field '{}' is required", guard.field),
            });
        }
        if let Some(value) = current
            && !value_matches_type(value, &guard.type_expr)
        {
            return Err(LiteError::TypeGuardViolation {
                collection: collection.to_owned(),
                detail: format!(
                    "field '{}' expected type {}, got {}",
                    guard.field,
                    guard.type_expr_text,
                    value.type_name()
                ),
            });
        }
    }
    let field_absent = current.is_none();
    if (!field_absent || guard.required)
        && let Some(check) = &guard.check_expr
    {
        let evaluated = check.eval_borrowed(&NestedRowLookup(row), crs)?;
        if !matches!(evaluated, Value::Bool(true) | Value::Null) {
            let expr_display = guard.check_text.as_deref().unwrap_or("CHECK");
            return Err(LiteError::TypeGuardViolation {
                collection: collection.to_owned(),
                detail: format!(
                    "field '{}' violated CHECK constraint ({expr_display})",
                    guard.field
                ),
            });
        }
    }
    Ok(())
}

fn is_guard_touched(
    guard_field: &str,
    assigned: &[&str],
    injected: &[String],
    computed: &[String],
) -> bool {
    let matches_name = |name: &str| {
        name == guard_field
            || guard_field
                .strip_prefix(name)
                .is_some_and(|rest| rest.starts_with('.'))
            || name
                .strip_prefix(guard_field)
                .is_some_and(|rest| rest.starts_with('.'))
    };
    assigned.iter().copied().any(matches_name)
        || injected.iter().map(String::as_str).any(matches_name)
        || computed.iter().map(String::as_str).any(matches_name)
}

fn lookup_segments<'a, 's>(
    map: &'a HashMap<String, Value>,
    mut segments: impl Iterator<Item = &'s str>,
) -> Option<&'a Value> {
    let first = segments.next()?;
    let mut current = map.get(first)?;
    for segment in segments {
        match current {
            Value::Object(nested) => current = nested.get(segment)?,
            _ => return None,
        }
    }
    Some(current)
}

fn lookup_path<'a>(map: &'a HashMap<String, Value>, path: &[String]) -> Option<&'a Value> {
    lookup_segments(map, path.iter().map(String::as_str))
}

/// Look up a top-level or dot-separated field path inside `map` without allocating.
pub(crate) fn lookup_dot_path<'a>(
    map: &'a HashMap<String, Value>,
    field: &str,
) -> Option<&'a Value> {
    if let Some(value) = map.get(field) {
        return Some(value);
    }
    if !field.contains('.') {
        return None;
    }
    lookup_segments(map, field.split('.'))
}

fn write_path(
    collection: &str,
    full_field: &str,
    path: &[String],
    prior: Option<&HashMap<String, Value>>,
    fields: &mut HashMap<String, Value>,
    value: Value,
) -> Result<(), LiteError> {
    let Some((first, rest)) = path.split_first() else {
        return Ok(());
    };
    if rest.is_empty() {
        fields.insert(first.clone(), value);
        return Ok(());
    }
    // Partial writes (`SetFields`) overwrite top-level keys in Loro, so seed a
    // newly touched parent object from `prior` to keep untouched sibling keys.
    if !fields.contains_key(first) {
        let base = match prior.and_then(|p| p.get(first)) {
            Some(Value::Object(existing)) => Value::Object(existing.clone()),
            Some(Value::Null) | None => Value::Object(HashMap::new()),
            Some(other) => {
                return Err(LiteError::TypeGuardViolation {
                    collection: collection.to_owned(),
                    detail: format!(
                        "cannot set nested field '{full_field}': '{first}' is {}, expected object",
                        other.type_name()
                    ),
                });
            }
        };
        fields.insert(first.clone(), base);
    }
    write_path_on_map(collection, full_field, path, fields, value)
}

fn write_path_on_map(
    collection: &str,
    full_field: &str,
    path: &[String],
    map: &mut HashMap<String, Value>,
    value: Value,
) -> Result<(), LiteError> {
    let Some((first, rest)) = path.split_first() else {
        return Ok(());
    };
    if rest.is_empty() {
        map.insert(first.clone(), value);
        return Ok(());
    }
    let slot = map
        .entry(first.clone())
        .or_insert_with(|| Value::Object(HashMap::new()));
    if matches!(slot, Value::Null) {
        *slot = Value::Object(HashMap::new());
    }
    let Value::Object(nested) = slot else {
        return Err(LiteError::TypeGuardViolation {
            collection: collection.to_owned(),
            detail: format!(
                "cannot set nested field '{full_field}': '{first}' is {}, expected object",
                slot.type_name()
            ),
        });
    };
    write_path_on_map(collection, full_field, rest, nested, value)
}

/// [`RowLookup`] adapter over `HashMap<String, Value>` supporting dot-path keys.
struct NestedRowLookup<'a>(&'a HashMap<String, Value>);

impl RowLookup for NestedRowLookup<'_> {
    fn get(&self, field: &str) -> Option<Cow<'_, Value>> {
        lookup_dot_path(self.0, field).map(Cow::Borrowed)
    }

    fn whole_row(&self) -> Value {
        Value::Object(self.0.clone())
    }
}
