// SPDX-License-Identifier: Apache-2.0

//! Compiler from declarative `$auth.*` / `jwt_claim(...)` RLS predicates to
//! `Vec<ScanFilter>`.

use nodedb_query::scan_filter::{FilterOp, ScanFilter};
use nodedb_types::Value;

use crate::error::LiteError;

use super::context::AuthContext;
use super::lexer::{
    is_field_ident, split_once_top_level_kw, split_once_top_level_sym, split_top_level_char,
    split_top_level_kw, strip_fn_call, strip_leading_kw, strip_outer_parens, strip_trailing_kw,
    unquote_string,
};
use super::value_cmp::{eval_cmp_values, swap_cmp_op, values_eq};

/// Compile a local RLS predicate expression against `auth`.
///
/// Supported constructs:
/// - `$auth.sub` (alias `$auth.id`), `$auth.org_id`, `$auth.roles`,
///   `$auth.permissions`, `$auth.act`, `$auth.impersonated_by`,
///   `$auth.custom.<key>`
/// - `jwt_claim('<path>')`
/// - `=`, `!=`, `<>`, `<`, `<=`, `>`, `>=`
/// - `IN`, `NOT IN`, `CONTAINS`, `= ANY(...)`
/// - `IS NULL`, `IS NOT NULL`
/// - `AND`, `OR`, `NOT`, parentheses `(...)`
///
/// Fails closed with [`LiteError::AuthorizationDenied`] when `auth` is `None`
/// or a referenced claim is missing (unless an `OR` sibling evaluates true).
pub fn compile_predicate(
    expr: &str,
    auth: Option<&AuthContext>,
) -> Result<Vec<ScanFilter>, LiteError> {
    let Some(auth) = auth else {
        return Err(LiteError::AuthorizationDenied {
            resource: "RLS predicate requires an authenticated context".into(),
        });
    };
    let trimmed = strip_outer_parens(expr.trim());
    if trimmed.is_empty() {
        return Err(LiteError::AuthorizationDenied {
            resource: "empty RLS predicate denied".into(),
        });
    }
    compile_expr(trimmed, auth).map_err(|err| LiteError::AuthorizationDenied {
        resource: err.into_message(),
    })
}

enum CompileErr {
    MissingClaim(String),
    InvalidPredicate(String),
}

impl CompileErr {
    fn into_message(self) -> String {
        match self {
            Self::MissingClaim(msg) | Self::InvalidPredicate(msg) => msg,
        }
    }
}

enum Operand {
    Field(String),
    Literal(Value),
    LiteralList(Vec<Value>),
    AuthRef(String),
    JwtClaim(String),
}

fn match_all() -> ScanFilter {
    ScanFilter {
        field: String::new(),
        op: FilterOp::MatchAll,
        value: Value::Null,
        clauses: Vec::new(),
        expr: None,
    }
}

fn always_false() -> ScanFilter {
    ScanFilter {
        field: String::new(),
        op: FilterOp::Not,
        value: Value::Null,
        clauses: Vec::new(),
        expr: None,
    }
}

fn is_match_all(filters: &[ScanFilter]) -> bool {
    filters.len() == 1 && filters[0].op == FilterOp::MatchAll
}

fn is_always_false(filters: &[ScanFilter]) -> bool {
    filters.len() == 1 && filters[0].op == FilterOp::Not && filters[0].clauses.is_empty()
}

fn compile_expr(expr: &str, auth: &AuthContext) -> Result<Vec<ScanFilter>, CompileErr> {
    let expr = strip_outer_parens(expr.trim());
    if expr.is_empty() {
        return Err(CompileErr::InvalidPredicate("empty RLS predicate".into()));
    }

    let or_parts = split_top_level_kw(expr, "OR");
    if or_parts.len() > 1 {
        let mut clauses = Vec::new();
        let mut last_missing: Option<String> = None;
        let mut matched_all = false;
        for part in or_parts {
            match compile_expr(part, auth) {
                Ok(group) if is_match_all(&group) => matched_all = true,
                Ok(group) if is_always_false(&group) => {}
                Ok(group) => clauses.push(group),
                Err(CompileErr::MissingClaim(msg)) => last_missing = Some(msg),
                Err(err @ CompileErr::InvalidPredicate(_)) => return Err(err),
            }
        }
        if matched_all {
            return Ok(vec![match_all()]);
        }
        if clauses.is_empty() {
            return match last_missing {
                Some(msg) => Err(CompileErr::MissingClaim(msg)),
                None => Ok(vec![always_false()]),
            };
        }
        if clauses.len() == 1 {
            return Ok(clauses.remove(0));
        }
        return Ok(vec![ScanFilter {
            field: String::new(),
            op: FilterOp::Or,
            value: Value::Null,
            clauses,
            expr: None,
        }]);
    }

    let and_parts = split_top_level_kw(expr, "AND");
    if and_parts.len() > 1 {
        let mut out = Vec::new();
        let mut denied = false;
        for part in and_parts {
            let group = compile_expr(part, auth)?;
            if is_always_false(&group) {
                denied = true;
            } else if !is_match_all(&group) {
                out.extend(group);
            }
        }
        return Ok(if denied {
            vec![always_false()]
        } else if out.is_empty() {
            vec![match_all()]
        } else {
            out
        });
    }

    if let Some(rest) = strip_leading_kw(expr, "NOT") {
        let inner = compile_expr(rest, auth)?;
        if is_match_all(&inner) {
            return Ok(vec![always_false()]);
        }
        if is_always_false(&inner) {
            return Ok(vec![match_all()]);
        }
        return Ok(vec![ScanFilter {
            field: String::new(),
            op: FilterOp::Not,
            value: Value::Null,
            clauses: vec![inner],
            expr: None,
        }]);
    }

    if let Some(lhs) = strip_trailing_kw(expr, "IS NOT NULL") {
        return compile_null_check(lhs, true, auth);
    }
    if let Some(lhs) = strip_trailing_kw(expr, "IS NULL") {
        return compile_null_check(lhs, false, auth);
    }
    if let Some((lhs, rhs)) = split_once_top_level_kw(expr, "NOT IN") {
        return compile_in(lhs, rhs, true, auth);
    }
    if let Some((lhs, rhs)) = split_once_top_level_kw(expr, "IN") {
        return compile_in(lhs, rhs, false, auth);
    }
    if let Some((lhs, rhs)) = split_once_top_level_kw(expr, "CONTAINS") {
        return compile_contains(lhs, rhs, auth);
    }
    for (tok, op) in [
        ("!=", FilterOp::Ne),
        ("<>", FilterOp::Ne),
        ("<=", FilterOp::Lte),
        (">=", FilterOp::Gte),
        ("=", FilterOp::Eq),
        ("<", FilterOp::Lt),
        (">", FilterOp::Gt),
    ] {
        if let Some((lhs, rhs)) = split_once_top_level_sym(expr, tok) {
            return compile_cmp(lhs, op, rhs, auth);
        }
    }

    Err(CompileErr::InvalidPredicate(format!(
        "unsupported RLS predicate '{expr}'"
    )))
}

fn parse_operand(raw: &str) -> Result<Operand, CompileErr> {
    let raw_trimmed = raw.trim();
    if raw_trimmed.starts_with('(') && raw_trimmed.ends_with(')') {
        let inner = &raw_trimmed[1..raw_trimmed.len() - 1];
        let items = split_top_level_char(inner, ',');
        if items.len() > 1 || inner.trim().is_empty() {
            let mut vals = Vec::new();
            for item in items {
                let item = item.trim();
                if item.is_empty() {
                    continue;
                }
                match parse_operand(item)? {
                    Operand::Literal(v) => vals.push(v),
                    _ => {
                        return Err(CompileErr::InvalidPredicate(format!(
                            "IN list expects literals, got '{item}'"
                        )));
                    }
                }
            }
            return Ok(Operand::LiteralList(vals));
        }
    }
    let s = strip_outer_parens(raw_trimmed);
    if let Some(inner) = strip_fn_call(s, "jwt_claim") {
        let path = unquote_string(inner.trim()).ok_or_else(|| {
            CompileErr::InvalidPredicate(format!(
                "jwt_claim() requires a quoted path, got '{inner}'"
            ))
        })?;
        return Ok(Operand::JwtClaim(path));
    }
    if let Some(path) = s.strip_prefix("$auth.") {
        if path.is_empty() {
            return Err(CompileErr::InvalidPredicate("empty $auth reference".into()));
        }
        return Ok(Operand::AuthRef(path.to_owned()));
    }
    if let Some(text) = unquote_string(s) {
        return Ok(Operand::Literal(Value::String(text)));
    }
    if s.eq_ignore_ascii_case("true") {
        return Ok(Operand::Literal(Value::Bool(true)));
    }
    if s.eq_ignore_ascii_case("false") {
        return Ok(Operand::Literal(Value::Bool(false)));
    }
    if s.eq_ignore_ascii_case("null") {
        return Ok(Operand::Literal(Value::Null));
    }
    if let Ok(i) = s.parse::<i64>() {
        return Ok(Operand::Literal(Value::Integer(i)));
    }
    if let Ok(f) = s.parse::<f64>() {
        return Ok(Operand::Literal(Value::Float(f)));
    }
    if is_field_ident(s) {
        return Ok(Operand::Field(s.to_owned()));
    }
    Err(CompileErr::InvalidPredicate(format!(
        "unsupported RLS operand '{s}'"
    )))
}

fn resolve_claim(op: &Operand, auth: &AuthContext) -> Result<Option<Value>, CompileErr> {
    match op {
        Operand::AuthRef(path) => auth
            .resolve_auth_ref(path)
            .map(Some)
            .ok_or_else(|| CompileErr::MissingClaim(format!("missing auth claim '$auth.{path}'"))),
        Operand::JwtClaim(path) => auth
            .jwt_claim(path)
            .map(Some)
            .ok_or_else(|| CompileErr::MissingClaim(format!("missing jwt claim '{path}'"))),
        Operand::Literal(v) => Ok(Some(v.clone())),
        Operand::LiteralList(vals) => Ok(Some(Value::Array(vals.clone()))),
        Operand::Field(_) => Ok(None),
    }
}

fn compile_null_check(
    raw: &str,
    is_not_null: bool,
    auth: &AuthContext,
) -> Result<Vec<ScanFilter>, CompileErr> {
    match parse_operand(raw)? {
        Operand::Field(field) => Ok(vec![ScanFilter {
            field,
            op: if is_not_null {
                FilterOp::IsNotNull
            } else {
                FilterOp::IsNull
            },
            value: Value::Null,
            clauses: Vec::new(),
            expr: None,
        }]),
        Operand::AuthRef(path) => Ok(vec![
            if auth.resolve_auth_ref(&path).is_some() == is_not_null {
                match_all()
            } else {
                always_false()
            },
        ]),
        Operand::JwtClaim(path) => Ok(vec![if auth.jwt_claim(&path).is_some() == is_not_null {
            match_all()
        } else {
            always_false()
        }]),
        Operand::Literal(v) => Ok(vec![if (!matches!(v, Value::Null)) == is_not_null {
            match_all()
        } else {
            always_false()
        }]),
        Operand::LiteralList(_) => Err(CompileErr::InvalidPredicate(
            "IS NULL cannot apply to a literal list".into(),
        )),
    }
}

fn compile_cmp(
    lhs_raw: &str,
    op: FilterOp,
    rhs_raw: &str,
    auth: &AuthContext,
) -> Result<Vec<ScanFilter>, CompileErr> {
    if let Some(inner) = strip_fn_call(rhs_raw.trim(), "any")
        && (op == FilterOp::Eq || op == FilterOp::Ne)
    {
        return compile_in(lhs_raw, inner, op == FilterOp::Ne, auth);
    }
    let lhs = parse_operand(lhs_raw)?;
    let rhs = parse_operand(rhs_raw)?;
    match (&lhs, &rhs) {
        (Operand::Field(field), _) => {
            let val = resolve_claim(&rhs, auth)?.ok_or_else(|| {
                CompileErr::InvalidPredicate("field-to-field RLS comparison unsupported".into())
            })?;
            Ok(vec![ScanFilter {
                field: field.clone(),
                op,
                value: val,
                clauses: Vec::new(),
                expr: None,
            }])
        }
        (_, Operand::Field(field)) => {
            let val = resolve_claim(&lhs, auth)?.ok_or_else(|| {
                CompileErr::InvalidPredicate("field-to-field RLS comparison unsupported".into())
            })?;
            Ok(vec![ScanFilter {
                field: field.clone(),
                op: swap_cmp_op(op),
                value: val,
                clauses: Vec::new(),
                expr: None,
            }])
        }
        _ => {
            let lv = resolve_claim(&lhs, auth)?.unwrap_or(Value::Null);
            let rv = resolve_claim(&rhs, auth)?.unwrap_or(Value::Null);
            Ok(vec![if eval_cmp_values(&lv, op, &rv) {
                match_all()
            } else {
                always_false()
            }])
        }
    }
}

fn compile_in(
    lhs_raw: &str,
    rhs_raw: &str,
    negated: bool,
    auth: &AuthContext,
) -> Result<Vec<ScanFilter>, CompileErr> {
    let lhs = parse_operand(lhs_raw)?;
    let rhs = parse_operand(rhs_raw)?;
    let Some(Value::Array(items)) = resolve_claim(&rhs, auth)? else {
        return Err(CompileErr::InvalidPredicate(
            "IN / ANY right-hand side must resolve to an array".into(),
        ));
    };
    match lhs {
        Operand::Field(field) => Ok(vec![ScanFilter {
            field,
            op: if negated {
                FilterOp::NotIn
            } else {
                FilterOp::In
            },
            value: Value::Array(items),
            clauses: Vec::new(),
            expr: None,
        }]),
        _ => {
            let lv = resolve_claim(&lhs, auth)?.unwrap_or(Value::Null);
            let found = items.iter().any(|item| values_eq(&lv, item));
            Ok(vec![if found != negated {
                match_all()
            } else {
                always_false()
            }])
        }
    }
}

fn compile_contains(
    lhs_raw: &str,
    rhs_raw: &str,
    auth: &AuthContext,
) -> Result<Vec<ScanFilter>, CompileErr> {
    let lhs = parse_operand(lhs_raw)?;
    let rhs = parse_operand(rhs_raw)?;
    match (&lhs, &rhs) {
        (Operand::Field(field), _) => {
            let rv = resolve_claim(&rhs, auth)?.ok_or_else(|| {
                CompileErr::InvalidPredicate("CONTAINS requires a resolved value".into())
            })?;
            Ok(vec![ScanFilter {
                field: field.clone(),
                op: FilterOp::ArrayContains,
                value: rv,
                clauses: Vec::new(),
                expr: None,
            }])
        }
        (_, Operand::Field(field)) => {
            let Some(Value::Array(items)) = resolve_claim(&lhs, auth)? else {
                return Err(CompileErr::InvalidPredicate(
                    "CONTAINS left-hand side must resolve to an array".into(),
                ));
            };
            Ok(vec![ScanFilter {
                field: field.clone(),
                op: FilterOp::In,
                value: Value::Array(items),
                clauses: Vec::new(),
                expr: None,
            }])
        }
        _ => {
            let Some(Value::Array(items)) = resolve_claim(&lhs, auth)? else {
                return Err(CompileErr::InvalidPredicate(
                    "CONTAINS left-hand side must resolve to an array".into(),
                ));
            };
            let rv = resolve_claim(&rhs, auth)?.unwrap_or(Value::Null);
            let found = items.iter().any(|item| values_eq(item, &rv));
            Ok(vec![if found { match_all() } else { always_false() }])
        }
    }
}
