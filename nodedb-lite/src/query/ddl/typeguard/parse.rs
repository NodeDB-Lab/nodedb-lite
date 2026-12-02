// SPDX-License-Identifier: Apache-2.0

//! Lexical parser for typeguard DDL statements.

use std::collections::HashSet;
use std::ops::ControlFlow;

use nodedb_types::TypeGuardFieldDef;

use crate::error::LiteError;

/// Parsed typeguard DDL statement.
#[derive(Debug, Clone, PartialEq)]
pub(in crate::query) enum TypeGuardStmt {
    Create {
        or_replace: bool,
        collection: String,
        fields: Vec<TypeGuardFieldDef>,
    },
    AlterAdd {
        collection: String,
        field: TypeGuardFieldDef,
    },
    AlterDrop {
        collection: String,
        field: String,
    },
    Drop {
        if_exists: bool,
        collection: String,
    },
    ShowOne {
        collection: String,
    },
    ShowAll,
    Validate {
        collection: String,
    },
}

impl TypeGuardStmt {
    /// Collection named by this statement, if any.
    pub(crate) fn collection(&self) -> Option<&str> {
        match self {
            Self::Create { collection, .. }
            | Self::AlterAdd { collection, .. }
            | Self::AlterDrop { collection, .. }
            | Self::Drop { collection, .. }
            | Self::ShowOne { collection }
            | Self::Validate { collection } => Some(collection),
            Self::ShowAll => None,
        }
    }
}

/// Whether `sql` begins with any typeguard DDL command prefix.
pub(in crate::query) fn claims_typeguard_ddl(sql: &str) -> bool {
    let mut pos = 0usize;
    let Some((first, p1)) = read_bare_word(sql, pos) else {
        return false;
    };
    let Some((second, p2)) = read_bare_word(sql, p1) else {
        return false;
    };
    if first.eq_ignore_ascii_case("CREATE") {
        if second.eq_ignore_ascii_case("TYPEGUARD") {
            return true;
        }
        return second.eq_ignore_ascii_case("OR")
            && read_bare_word(sql, p2).is_some_and(|(w, p3)| {
                pos = p3;
                w.eq_ignore_ascii_case("REPLACE")
                    && read_bare_word(sql, pos)
                        .is_some_and(|(t, _)| t.eq_ignore_ascii_case("TYPEGUARD"))
            });
    }
    if first.eq_ignore_ascii_case("ALTER")
        || first.eq_ignore_ascii_case("DROP")
        || first.eq_ignore_ascii_case("VALIDATE")
    {
        return second.eq_ignore_ascii_case("TYPEGUARD");
    }
    first.eq_ignore_ascii_case("SHOW")
        && (second.eq_ignore_ascii_case("TYPEGUARD") || second.eq_ignore_ascii_case("TYPEGUARDS"))
}

/// Parse a typeguard DDL statement if `sql` targets typeguards.
pub(in crate::query) fn parse_typeguard_ddl(sql: &str) -> Option<Result<TypeGuardStmt, LiteError>> {
    if !claims_typeguard_ddl(sql) {
        return None;
    }
    Some(parse_claimed(sql))
}

fn parse_claimed(sql: &str) -> Result<TypeGuardStmt, LiteError> {
    let clean = strip_trailing_semicolon(sql)?;
    let (first, pos) = read_bare_word(clean, 0).ok_or_else(|| bad_syntax("empty statement"))?;
    if first.eq_ignore_ascii_case("CREATE") {
        parse_create(clean, pos)
    } else if first.eq_ignore_ascii_case("ALTER") {
        parse_alter(clean, pos)
    } else if first.eq_ignore_ascii_case("DROP") {
        parse_drop(clean, pos)
    } else if first.eq_ignore_ascii_case("SHOW") {
        parse_show(clean, pos)
    } else if first.eq_ignore_ascii_case("VALIDATE") {
        parse_validate(clean, pos)
    } else {
        Err(bad_syntax("unrecognized typeguard statement"))
    }
}

fn parse_create(sql: &str, pos: usize) -> Result<TypeGuardStmt, LiteError> {
    let (kw, mut pos) = read_bare_word(sql, pos).ok_or_else(|| bad_syntax("expected TYPEGUARD"))?;
    let or_replace = if kw.eq_ignore_ascii_case("OR") {
        pos = expect_keyword(sql, pos, "REPLACE", "OR")?;
        pos = expect_keyword(sql, pos, "TYPEGUARD", "OR REPLACE")?;
        true
    } else if kw.eq_ignore_ascii_case("TYPEGUARD") {
        false
    } else {
        return Err(bad_syntax("expected TYPEGUARD"));
    };

    pos = expect_keyword(sql, pos, "ON", "CREATE TYPEGUARD")?;
    let (collection, after_coll) = read_ident(sql, pos, "collection", true)?;
    let rest = sql[after_coll..].trim();
    if !rest.starts_with('(') {
        return Err(bad_syntax(
            "CREATE TYPEGUARD requires a parenthesized field list",
        ));
    }
    let close = find_matching_paren(rest, 0)?;
    if !rest[close + 1..].trim().is_empty() {
        return Err(bad_syntax("unexpected trailing tokens after field list"));
    }
    let body = rest[1..close].trim();
    if body.is_empty() {
        return Err(bad_syntax(
            "CREATE TYPEGUARD requires at least one field definition",
        ));
    }
    let parts = split_top_level_commas(body);
    let mut fields = Vec::with_capacity(parts.len());
    let mut seen = HashSet::with_capacity(parts.len());
    for part in parts {
        let trimmed = part.trim();
        if trimmed.is_empty() {
            return Err(bad_syntax("empty field definition in CREATE TYPEGUARD"));
        }
        let def = parse_field_def(trimmed)?;
        if !seen.insert(def.field.clone()) {
            return Err(bad_syntax(&format!(
                "duplicate field '{}' in CREATE TYPEGUARD",
                def.field
            )));
        }
        fields.push(def);
    }
    Ok(TypeGuardStmt::Create {
        or_replace,
        collection,
        fields,
    })
}

fn parse_alter(sql: &str, mut pos: usize) -> Result<TypeGuardStmt, LiteError> {
    pos = expect_keyword(sql, pos, "TYPEGUARD", "ALTER")?;
    pos = expect_keyword(sql, pos, "ON", "ALTER TYPEGUARD")?;
    let (collection, after_coll) = read_ident(sql, pos, "collection", true)?;
    let (action, after_action) =
        read_bare_word(sql, after_coll).ok_or_else(|| bad_syntax("expected ADD or DROP"))?;
    if action.eq_ignore_ascii_case("ADD") {
        let def_raw = sql[after_action..].trim();
        if def_raw.is_empty() {
            return Err(bad_syntax(
                "ALTER TYPEGUARD ADD requires a field definition",
            ));
        }
        return Ok(TypeGuardStmt::AlterAdd {
            collection,
            field: parse_field_def(def_raw)?,
        });
    }
    if action.eq_ignore_ascii_case("DROP") {
        let (field, end) = read_field_name(sql, after_action)?;
        if !sql[end..].trim().is_empty() {
            return Err(bad_syntax("unexpected trailing tokens after DROP field"));
        }
        return Ok(TypeGuardStmt::AlterDrop { collection, field });
    }
    Err(bad_syntax("expected ADD or DROP in ALTER TYPEGUARD"))
}

fn parse_drop(sql: &str, mut pos: usize) -> Result<TypeGuardStmt, LiteError> {
    pos = expect_keyword(sql, pos, "TYPEGUARD", "DROP")?;
    let mut if_exists = false;
    if let Some((word, after_if)) = read_bare_word(sql, pos)
        && word.eq_ignore_ascii_case("IF")
    {
        pos = expect_keyword(sql, after_if, "EXISTS", "DROP TYPEGUARD IF")?;
        if_exists = true;
    }
    pos = expect_keyword(sql, pos, "ON", "DROP TYPEGUARD")?;
    let (collection, end) = read_ident(sql, pos, "collection", true)?;
    if !sql[end..].trim().is_empty() {
        return Err(bad_syntax("unexpected trailing tokens in DROP TYPEGUARD"));
    }
    Ok(TypeGuardStmt::Drop {
        if_exists,
        collection,
    })
}

fn parse_show(sql: &str, pos: usize) -> Result<TypeGuardStmt, LiteError> {
    let (kw, after_kw) =
        read_bare_word(sql, pos).ok_or_else(|| bad_syntax("expected TYPEGUARD"))?;
    let rest = sql[after_kw..].trim();
    if kw.eq_ignore_ascii_case("TYPEGUARDS") {
        if rest.is_empty() {
            return Ok(TypeGuardStmt::ShowAll);
        }
        return Err(bad_syntax(
            "unexpected trailing tokens after SHOW TYPEGUARDS",
        ));
    }
    if !kw.eq_ignore_ascii_case("TYPEGUARD") {
        return Err(bad_syntax("expected TYPEGUARD or TYPEGUARDS"));
    }
    let after_on = expect_keyword(sql, after_kw, "ON", "SHOW TYPEGUARD")?;
    let (collection, end) = read_ident(sql, after_on, "collection", true)?;
    if !sql[end..].trim().is_empty() {
        return Err(bad_syntax("unexpected trailing tokens in SHOW TYPEGUARD"));
    }
    Ok(TypeGuardStmt::ShowOne { collection })
}

fn parse_validate(sql: &str, mut pos: usize) -> Result<TypeGuardStmt, LiteError> {
    pos = expect_keyword(sql, pos, "TYPEGUARD", "VALIDATE")?;
    pos = expect_keyword(sql, pos, "ON", "VALIDATE TYPEGUARD")?;
    let (collection, end) = read_ident(sql, pos, "collection", true)?;
    if !sql[end..].trim().is_empty() {
        return Err(bad_syntax(
            "unexpected trailing tokens in VALIDATE TYPEGUARD",
        ));
    }
    Ok(TypeGuardStmt::Validate { collection })
}

fn parse_field_def(raw: &str) -> Result<TypeGuardFieldDef, LiteError> {
    let (field, pos) = read_field_name(raw, 0)?;
    let tail_after_field = &raw[pos..];
    let rest = tail_after_field.trim_start();
    if rest.is_empty() || tail_after_field.len() == rest.len() {
        return Err(bad_syntax(&format!(
            "field '{field}' requires a type expression"
        )));
    }
    const MODIFIERS: &[&str] = &["REQUIRED", "CHECK", "DEFAULT", "VALUE"];
    let type_end = find_first_top_level_keyword(rest, MODIFIERS).unwrap_or(rest.len());
    let type_expr: String = rest[..type_end]
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ");
    if type_expr.is_empty() {
        return Err(bad_syntax(&format!(
            "field '{field}' requires a type expression"
        )));
    }

    let (mut required, mut check_expr, mut default_expr, mut value_expr) =
        (false, None, None, None);
    let mut cur = skip_ws(rest, type_end);
    while cur < rest.len() {
        let (kw, after_kw) = read_bare_word(rest, cur)
            .ok_or_else(|| bad_syntax(&format!("unexpected token in field '{field}'")))?;
        if kw.eq_ignore_ascii_case("REQUIRED") {
            if required {
                return Err(bad_syntax(&format!(
                    "duplicate REQUIRED on field '{field}'"
                )));
            }
            required = true;
            cur = skip_ws(rest, after_kw);
        } else if kw.eq_ignore_ascii_case("CHECK") {
            if check_expr.is_some() {
                return Err(bad_syntax(&format!("duplicate CHECK on field '{field}'")));
            }
            let open = skip_ws(rest, after_kw);
            if !rest[open..].starts_with('(') {
                return Err(bad_syntax(&format!(
                    "field '{field}': CHECK requires '(...)'"
                )));
            }
            let close = find_matching_paren(rest, open)?;
            let inner = rest[open + 1..close].trim();
            if inner.is_empty() {
                return Err(bad_syntax(&format!(
                    "field '{field}': CHECK cannot be empty"
                )));
            }
            check_expr = Some(inner.to_string());
            cur = skip_ws(rest, close + 1);
        } else if kw.eq_ignore_ascii_case("DEFAULT") || kw.eq_ignore_ascii_case("VALUE") {
            let is_default = kw.eq_ignore_ascii_case("DEFAULT");
            if default_expr.is_some() || value_expr.is_some() {
                return Err(bad_syntax(&format!(
                    "field '{field}' cannot set both DEFAULT and VALUE"
                )));
            }
            let expr_start = skip_ws(rest, after_kw);
            let expr_rel_end = find_first_top_level_keyword(&rest[expr_start..], MODIFIERS)
                .unwrap_or(rest.len() - expr_start);
            let expr_text = rest[expr_start..expr_start + expr_rel_end].trim();
            if expr_text.is_empty() {
                return Err(bad_syntax(&format!(
                    "field '{field}': {kw} requires an expression"
                )));
            }
            *(if is_default {
                &mut default_expr
            } else {
                &mut value_expr
            }) = Some(expr_text.to_string());
            cur = skip_ws(rest, expr_start + expr_rel_end);
        } else {
            return Err(bad_syntax(&format!(
                "unexpected clause '{kw}' on field '{field}'"
            )));
        }
    }

    Ok(TypeGuardFieldDef {
        field,
        type_expr,
        required,
        check_expr,
        default_expr,
        value_expr,
    })
}

fn bad_syntax(detail: &str) -> LiteError {
    LiteError::BadRequest {
        detail: format!("typeguard syntax error: {detail}"),
    }
}

fn skip_ws(s: &str, mut pos: usize) -> usize {
    while let Some(ch) = s[pos..].chars().next() {
        if !ch.is_whitespace() {
            break;
        }
        pos += ch.len_utf8();
    }
    pos
}

fn read_bare_word(s: &str, pos: usize) -> Option<(&str, usize)> {
    let start = skip_ws(s, pos);
    let rest = s.get(start..)?;
    let len = rest
        .find(|c: char| c.is_whitespace() || matches!(c, '(' | ')' | ',' | ';' | '"' | '\''))
        .unwrap_or(rest.len());
    (len > 0).then(|| (&rest[..len], start + len))
}

fn expect_keyword(sql: &str, pos: usize, kw: &str, ctx: &str) -> Result<usize, LiteError> {
    let Some((word, next)) = read_bare_word(sql, pos) else {
        return Err(bad_syntax(&format!("expected '{kw}' after {ctx}")));
    };
    if !word.eq_ignore_ascii_case(kw) {
        return Err(bad_syntax(&format!(
            "expected '{kw}' after {ctx}, found '{word}'"
        )));
    }
    Ok(next)
}

fn read_field_name(s: &str, pos: usize) -> Result<(String, usize), LiteError> {
    let (name, end) = read_ident(s, pos, "field name", false)?;
    if name.starts_with('.') || name.ends_with('.') || name.contains("..") {
        return Err(bad_syntax(&format!("invalid field path '{name}'")));
    }
    Ok((name, end))
}

fn read_ident(
    s: &str,
    pos: usize,
    what: &str,
    lowercase_quoted: bool,
) -> Result<(String, usize), LiteError> {
    let start = skip_ws(s, pos);
    if start >= s.len() {
        return Err(bad_syntax(&format!("expected {what}")));
    }
    if s.as_bytes()[start] == b'"' {
        let (name, end) = decode_double_quoted(s, start)?;
        return Ok((
            if lowercase_quoted {
                name.to_lowercase()
            } else {
                name
            },
            end,
        ));
    }
    let (raw, end) =
        read_bare_word(s, start).ok_or_else(|| bad_syntax(&format!("expected {what}")))?;
    Ok((raw.to_lowercase(), end))
}

fn decode_double_quoted(s: &str, start: usize) -> Result<(String, usize), LiteError> {
    let mut out = String::new();
    let mut pos = start + 1;
    while let Some(ch) = s[pos..].chars().next() {
        pos += ch.len_utf8();
        if ch == '"' {
            if s[pos..].starts_with('"') {
                out.push('"');
                pos += 1;
                continue;
            }
            if out.is_empty() || out.chars().any(char::is_control) {
                return Err(bad_syntax("invalid quoted identifier"));
            }
            return Ok((out, pos));
        }
        out.push(ch);
    }
    Err(bad_syntax("unterminated quoted identifier"))
}

/// Walk `s[start..]` outside `'...'` and `"..."`, invoking `f(pos, byte, depth)`.
fn walk_sql<T>(
    s: &str,
    start: usize,
    mut f: impl FnMut(usize, u8, usize) -> ControlFlow<T>,
) -> Option<T> {
    let bytes = s.as_bytes();
    let mut in_single = false;
    let mut in_double = false;
    let mut depth = 0usize;
    let mut i = start;
    while i < bytes.len() {
        match bytes[i] {
            b'\'' if !in_double => {
                if in_single && bytes.get(i + 1) == Some(&b'\'') {
                    i += 2;
                    continue;
                }
                in_single = !in_single;
            }
            b'"' if !in_single => {
                if in_double && bytes.get(i + 1) == Some(&b'"') {
                    i += 2;
                    continue;
                }
                in_double = !in_double;
            }
            b'(' if !in_single && !in_double => {
                depth += 1;
                if let ControlFlow::Break(res) = f(i, b'(', depth) {
                    return Some(res);
                }
            }
            b')' if !in_single && !in_double => {
                depth = depth.saturating_sub(1);
                if let ControlFlow::Break(res) = f(i, b')', depth) {
                    return Some(res);
                }
            }
            b if !in_single && !in_double => {
                if let ControlFlow::Break(res) = f(i, b, depth) {
                    return Some(res);
                }
            }
            _ => {}
        }
        i += 1;
    }
    None
}

fn strip_trailing_semicolon(sql: &str) -> Result<&str, LiteError> {
    match walk_sql(sql, 0, |i, b, depth| {
        if b == b';' && depth == 0 {
            ControlFlow::Break(i)
        } else {
            ControlFlow::Continue(())
        }
    }) {
        Some(pos) => {
            if !sql[pos + 1..].trim().is_empty() {
                return Err(bad_syntax("unexpected tokens after ';'"));
            }
            Ok(sql[..pos].trim())
        }
        None => Ok(sql.trim()),
    }
}

fn find_matching_paren(s: &str, open: usize) -> Result<usize, LiteError> {
    walk_sql(s, open, |i, b, depth| {
        if b == b')' && depth == 0 {
            ControlFlow::Break(i)
        } else {
            ControlFlow::Continue(())
        }
    })
    .ok_or_else(|| bad_syntax("unclosed '('"))
}

fn split_top_level_commas(s: &str) -> Vec<&str> {
    let mut parts = Vec::new();
    let mut start = 0usize;
    let _: Option<()> = walk_sql(s, 0, |i, b, depth| {
        if b == b',' && depth == 0 {
            parts.push(&s[start..i]);
            start = i + 1;
        }
        ControlFlow::Continue(())
    });
    parts.push(&s[start..]);
    parts
}

fn find_first_top_level_keyword(s: &str, keywords: &[&str]) -> Option<usize> {
    let bytes = s.as_bytes();
    walk_sql(s, 0, |i, b, depth| {
        let prev_ok = i == 0
            || !(bytes[i - 1].is_ascii_alphanumeric() || matches!(bytes[i - 1], b'_' | b'.'));
        if depth == 0 && (b.is_ascii_alphabetic() || b == b'_') && prev_ok {
            let mut end = i + 1;
            while end < bytes.len() && (bytes[end].is_ascii_alphanumeric() || bytes[end] == b'_') {
                end += 1;
            }
            let next_ok = !bytes.get(end).is_some_and(|c| *c == b'.');
            if next_ok && keywords.iter().any(|kw| s[i..end].eq_ignore_ascii_case(kw)) {
                return ControlFlow::Break(i);
            }
        }
        ControlFlow::Continue(())
    })
}
