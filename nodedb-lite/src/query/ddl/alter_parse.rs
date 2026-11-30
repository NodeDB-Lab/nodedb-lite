// SPDX-License-Identifier: Apache-2.0

//! Lexical parser for `ALTER {TABLE | COLLECTION} <name> ADD [COLUMN] <col_def>`.
//!
//! Tracks single-quoted literals (`'...'` with `''`), double-quoted identifiers
//! (`"..."` with `""`), and parentheses so trailing semicolons, quoted names,
//! and clause exclusions (`ADD CONSTRAINT`, `ADD PERIOD LOCK`,
//! `ADD TRANSITION CHECK`) are handled without fragile substring checks.

use crate::error::LiteError;

/// Parsed target collection name and raw column definition span.
pub(super) struct ParsedAlterAddColumn {
    pub(super) table_name: String,
    pub(super) col_def_raw: String,
}

struct IdentToken {
    value: String,
    quoted: bool,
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

/// Decode a double-quoted SQL identifier starting at `pos` (the opening `"`).
/// Returns `(decoded_value, byte_offset_after_closing_quote)`.
fn decode_double_quoted(s: &str, start: usize, what: &str) -> Result<(String, usize), LiteError> {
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
            if out.is_empty() {
                return Err(LiteError::Query(format!(
                    "{what}: quoted identifier must not be empty"
                )));
            }
            if out.chars().any(char::is_control) {
                return Err(LiteError::Query(format!(
                    "{what}: identifier must not contain control characters"
                )));
            }
            return Ok((out, pos));
        }
        out.push(ch);
    }
    Err(LiteError::Query(format!(
        "{what}: unterminated quoted identifier"
    )))
}

fn read_ident_token(
    s: &str,
    pos: usize,
    what: &str,
) -> Result<Option<(IdentToken, usize)>, LiteError> {
    let pos = skip_ws(s, pos);
    if pos >= s.len() {
        return Ok(None);
    }
    if s.as_bytes()[pos] == b'"' {
        let (value, next) = decode_double_quoted(s, pos, what)?;
        return Ok(Some((
            IdentToken {
                value,
                quoted: true,
            },
            next,
        )));
    }
    let rest = &s[pos..];
    let len = rest
        .find(|c: char| c.is_whitespace() || matches!(c, ';' | '(' | ')' | ',' | '\'' | '"'))
        .unwrap_or(rest.len());
    if len == 0 {
        return Ok(None);
    }
    Ok(Some((
        IdentToken {
            value: rest[..len].to_string(),
            quoted: false,
        },
        pos + len,
    )))
}

fn is_bare_kw(tok: &IdentToken, kw: &str) -> bool {
    !tok.quoted && tok.value.eq_ignore_ascii_case(kw)
}

/// Strip a single top-level trailing `;` outside quotes and parentheses.
fn strip_trailing_semicolon(rest: &str) -> Result<&str, LiteError> {
    let bytes = rest.as_bytes();
    let mut in_single = false;
    let mut in_double = false;
    let mut depth = 0usize;
    let mut i = 0usize;
    while i < bytes.len() {
        let b = bytes[i];
        if in_single {
            if b == b'\'' {
                if bytes.get(i + 1) == Some(&b'\'') {
                    i += 2;
                    continue;
                }
                in_single = false;
            }
            i += 1;
            continue;
        }
        if in_double {
            if b == b'"' {
                if bytes.get(i + 1) == Some(&b'"') {
                    i += 2;
                    continue;
                }
                in_double = false;
            }
            i += 1;
            continue;
        }
        match b {
            b'\'' => in_single = true,
            b'"' => in_double = true,
            b'(' => depth += 1,
            b')' => depth = depth.saturating_sub(1),
            b';' if depth == 0 => {
                if !rest[i + 1..].trim().is_empty() {
                    return Err(LiteError::Query(
                        "unexpected tokens after ';' in ALTER statement".into(),
                    ));
                }
                return Ok(rest[..i].trim());
            }
            _ => {}
        }
        i += 1;
    }
    Ok(rest.trim())
}

/// Parse `ALTER {TABLE | COLLECTION} <name> ADD [COLUMN] <col_def>[;]`.
///
/// Returns `Ok(None)` when `sql` is not an `ALTER ADD COLUMN` statement
/// (including `ADD CONSTRAINT`, `ADD PERIOD LOCK`, and `ADD TRANSITION CHECK`).
pub(super) fn parse_alter_add_column(sql: &str) -> Result<Option<ParsedAlterAddColumn>, LiteError> {
    let Some((t1, p1)) = read_ident_token(sql, 0, "ALTER")? else {
        return Ok(None);
    };
    if !is_bare_kw(&t1, "ALTER") {
        return Ok(None);
    }
    let Some((t2, p2)) = read_ident_token(sql, p1, "ALTER")? else {
        return Ok(None);
    };
    if !is_bare_kw(&t2, "TABLE") && !is_bare_kw(&t2, "COLLECTION") {
        return Ok(None);
    }
    let Some((target, p3)) = read_ident_token(sql, p2, "ALTER collection name")? else {
        return Ok(None);
    };
    let Some((t4, p4)) = read_ident_token(sql, p3, "ALTER")? else {
        return Ok(None);
    };
    if !is_bare_kw(&t4, "ADD") {
        return Ok(None);
    }

    let after_add = skip_ws(sql, p4);
    let mut def_start = after_add;
    if let Some((next, p_next)) = read_ident_token(sql, after_add, "ALTER ADD")? {
        if is_bare_kw(&next, "CONSTRAINT") {
            return Ok(None);
        }
        if is_bare_kw(&next, "PERIOD")
            && let Some((second, _)) = read_ident_token(sql, p_next, "ALTER ADD")?
            && is_bare_kw(&second, "LOCK")
        {
            return Ok(None);
        }
        if is_bare_kw(&next, "TRANSITION")
            && let Some((second, _)) = read_ident_token(sql, p_next, "ALTER ADD")?
            && is_bare_kw(&second, "CHECK")
        {
            return Ok(None);
        }
        if is_bare_kw(&next, "COLUMN") {
            def_start = skip_ws(sql, p_next);
        }
    }

    let col_def_raw = strip_trailing_semicolon(&sql[def_start..])?;
    if col_def_raw.is_empty() {
        return Err(LiteError::Query(
            "ALTER ADD COLUMN requires a column definition".into(),
        ));
    }

    Ok(Some(ParsedAlterAddColumn {
        table_name: target.value.to_lowercase(),
        col_def_raw: col_def_raw.to_string(),
    }))
}

/// Whether `sql` is an `ALTER {TABLE | COLLECTION} ... ADD [COLUMN]` statement
/// (excluding `ADD CONSTRAINT`, `ADD PERIOD LOCK`, and `ADD TRANSITION CHECK`).
pub(in crate::query) fn is_alter_add_column(sql: &str) -> bool {
    !matches!(parse_alter_add_column(sql), Ok(None))
}

/// Split `<col_name> <type_and_modifiers>` from a column definition string,
/// decoding a quoted column identifier (`"..."`) or lowercasing a bare name.
pub(super) fn split_col_def(s: &str) -> Result<(String, &str), LiteError> {
    let trimmed = s.trim();
    if trimmed.is_empty() {
        return Err(LiteError::Query(format!(
            "column definition requires at least name and type, got: '{s}'"
        )));
    }
    if trimmed.starts_with('"') {
        let (name, after_quote) = decode_double_quoted(trimmed, 0, "column definition")?;
        let tail = &trimmed[after_quote..];
        let rest = tail.trim_start();
        if rest.is_empty() || tail.len() == rest.len() {
            return Err(LiteError::Query(format!(
                "column definition requires at least name and type, got: '{s}'"
            )));
        }
        return Ok((name, rest));
    }
    let Some(first_ws) = trimmed.find(char::is_whitespace) else {
        return Err(LiteError::Query(format!(
            "column definition requires at least name and type, got: '{s}'"
        )));
    };
    let name = trimmed[..first_ws].to_lowercase();
    let rest = trimmed[first_ws..].trim_start();
    if rest.is_empty() {
        return Err(LiteError::Query(format!(
            "column definition requires at least name and type, got: '{s}'"
        )));
    }
    Ok((name, rest))
}

/// Decode a collection name from `DESCRIBE <name>`, unquoting `"..."` and
/// lowercasing to match catalog storage keys.
pub(super) fn decode_collection_ident(raw: &str) -> Result<String, LiteError> {
    let trimmed = raw.trim();
    if trimmed.starts_with('"') {
        let (decoded, end) = decode_double_quoted(trimmed, 0, "DESCRIBE")?;
        if !trimmed[end..].trim().is_empty() {
            return Err(LiteError::Query(format!(
                "unexpected tokens in collection identifier '{raw}'"
            )));
        }
        return Ok(decoded.to_lowercase());
    }
    if trimmed.is_empty() {
        return Err(LiteError::Query("expected collection name".into()));
    }
    Ok(trimmed.to_lowercase())
}

/// The leading bare type keyword of a declared type string, stopping before
/// whitespace, `(`, or `,`.
pub(super) fn leading_type_token(declared_type: &str) -> &str {
    let trimmed = declared_type.trim_start();
    let end = trimmed
        .find(|c: char| c.is_whitespace() || c == '(' || c == ',')
        .unwrap_or(trimmed.len());
    &trimmed[..end]
}

/// Whether `declared_type` declares a `SERIAL` or `BIGSERIAL` column.
pub(super) fn is_serial_type(declared_type: &str) -> bool {
    let token = leading_type_token(declared_type);
    token.eq_ignore_ascii_case("SERIAL") || token.eq_ignore_ascii_case("BIGSERIAL")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_table_and_collection_forms_with_quotes_and_semicolon() {
        let p = parse_alter_add_column(
            "alter collection \"MyTable\" add \"My Col\" TEXT DEFAULT 'ADD CONSTRAINT; (x)';  ",
        )
        .expect("parses")
        .expect("matched");
        assert_eq!(p.table_name, "mytable");
        assert_eq!(
            p.col_def_raw,
            "\"My Col\" TEXT DEFAULT 'ADD CONSTRAINT; (x)'"
        );
        let (col_name, col_type) = split_col_def(&p.col_def_raw).expect("split");
        assert_eq!(col_name, "My Col");
        assert_eq!(col_type, "TEXT DEFAULT 'ADD CONSTRAINT; (x)'");

        let p2 = parse_alter_add_column(
            "ALTER\nTABLE\torders\nADD\tCOLUMN\tdoubled INT GENERATED ALWAYS AS (price * 2);",
        )
        .expect("parses")
        .expect("matched");
        assert_eq!(p2.table_name, "orders");
        assert_eq!(
            p2.col_def_raw,
            "doubled INT GENERATED ALWAYS AS (price * 2)"
        );

        let p3 = parse_alter_add_column("ALTER COLLECTION docs ADD payload any")
            .expect("parses")
            .expect("matched");
        let (col3, ty3) = split_col_def(&p3.col_def_raw).expect("split");
        assert_eq!(col3, "payload");
        assert_eq!(ty3, "any");
    }

    #[test]
    fn excludes_non_column_add_clauses_and_other_alter_ops() {
        for sql in [
            "ALTER TABLE t ADD CONSTRAINT c CHECK (n > 0)",
            "ALTER COLLECTION t ADD CONSTRAINT c UNIQUE (a)",
            "ALTER COLLECTION t ADD PERIOD LOCK ON period_col",
            "ALTER COLLECTION t ADD TRANSITION CHECK status",
            "ALTER TABLE t DROP COLUMN x",
            "ALTER COLLECTION t RENAME COLUMN a TO b",
            "ALTER COLLECTION t_add_foo DROP COLUMN x",
        ] {
            assert!(!is_alter_add_column(sql), "should not match: {sql}");
        }
        assert!(is_alter_add_column("ALTER TABLE t ADD \"constraint\" INT"));
        assert!(is_alter_add_column("ALTER TABLE t ADD period INT"));
    }

    #[test]
    fn detects_serial_type_only_in_type_position() {
        assert!(is_serial_type("SERIAL"));
        assert!(is_serial_type("bigserial NOT NULL"));
        assert!(!is_serial_type("TEXT DEFAULT 'SERIAL'"));
    }
}
