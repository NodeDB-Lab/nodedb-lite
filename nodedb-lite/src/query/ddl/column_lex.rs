// SPDX-License-Identifier: Apache-2.0

//! Lexical scanning helpers for SQL column definitions.
//!
//! Tracks single-quoted string literals (`'...'` with `''` escapes) and
//! parenthesis depth so keywords, commas, and `GENERATED` spans are found
//! only at the right nesting level.

use std::ops::ControlFlow;

use crate::error::LiteError;

/// Walk bytes of `s` tracking single-quoted SQL literals (with `''` escapes)
/// and parenthesis nesting depth. Calls `f(index, byte, &mut depth)` for
/// every byte outside single quotes.
pub(super) fn walk_outside_quotes(
    s: &str,
    mut f: impl FnMut(usize, u8, &mut usize) -> ControlFlow<usize>,
) -> Option<usize> {
    let bytes = s.as_bytes();
    let mut depth = 0usize;
    let mut in_quote = false;
    let mut i = 0usize;
    while i < bytes.len() {
        let b = bytes[i];
        if in_quote {
            if b == b'\'' {
                if bytes.get(i + 1) == Some(&b'\'') {
                    i += 2;
                    continue;
                }
                in_quote = false;
            }
            i += 1;
            continue;
        }
        if b == b'\'' {
            in_quote = true;
            i += 1;
            continue;
        }
        if let ControlFlow::Break(pos) = f(i, b, &mut depth) {
            return Some(pos);
        }
        match b {
            b'(' => depth += 1,
            b')' => depth = depth.saturating_sub(1),
            _ => {}
        }
        i += 1;
    }
    None
}

fn keyword_matches_at(s: &str, i: usize, kw: &str) -> bool {
    let end = i + kw.len();
    end <= s.len()
        && s.is_char_boundary(i)
        && s.is_char_boundary(end)
        && s[i..end].eq_ignore_ascii_case(kw)
        && s.as_bytes()
            .get(end)
            .is_none_or(|next| next.is_ascii_whitespace())
}

pub(super) fn find_any_keyword_outside(s: &str, keywords: &[&str]) -> Option<usize> {
    walk_outside_quotes(s, |i, _, depth| {
        if *depth == 0
            && (i == 0 || s.as_bytes()[i - 1].is_ascii_whitespace())
            && keywords.iter().any(|kw| keyword_matches_at(s, i, kw))
        {
            ControlFlow::Break(i)
        } else {
            ControlFlow::Continue(())
        }
    })
}

pub(super) fn find_keyword_outside(s: &str, kw: &str) -> Option<usize> {
    find_any_keyword_outside(s, &[kw])
}

pub(super) fn contains_keyword_pair(s: &str, first: &str, second: &str) -> bool {
    walk_outside_quotes(s, |i, _, depth| {
        if *depth == 0
            && (i == 0 || s.as_bytes()[i - 1].is_ascii_whitespace())
            && keyword_matches_at(s, i, first)
        {
            let rest = s[i + first.len()..].trim_start();
            if keyword_matches_at(rest, 0, second) {
                return ControlFlow::Break(i);
            }
        }
        ControlFlow::Continue(())
    })
    .is_some()
}

pub(super) fn parse_default_expr(s: &str, find_keyword_start: fn(&str) -> usize) -> Option<String> {
    let pos = find_keyword_outside(s, "DEFAULT")?;
    let after_default = s[pos + "DEFAULT".len()..].trim();
    if after_default.is_empty() {
        return None;
    }
    let end = find_keyword_start(after_default);
    let expr = after_default[..end].trim();
    if expr.is_empty() {
        None
    } else {
        Some(expr.to_string())
    }
}

/// Find the byte index of the closing `)` matching the `(` at `open_paren`,
/// ignoring parentheses inside single-quoted SQL literals.
fn matching_paren_end(s: &str, open_paren: usize) -> Option<usize> {
    let rel_end = walk_outside_quotes(&s[open_paren..], |pos, b, depth| {
        if b == b')' && *depth == 1 {
            ControlFlow::Break(pos)
        } else {
            ControlFlow::Continue(())
        }
    })?;
    Some(open_paren + rel_end)
}

/// Extract the substring inside the first top-level `(...)` in `sql`, ignoring
/// parentheses inside single-quoted SQL literals.
pub(super) fn extract_paren_body<'a>(
    sql: &'a str,
    missing_err: &str,
) -> Result<&'a str, LiteError> {
    let paren_start = walk_outside_quotes(sql, |i, b, _| {
        if b == b'(' {
            ControlFlow::Break(i)
        } else {
            ControlFlow::Continue(())
        }
    })
    .ok_or_else(|| LiteError::Query(missing_err.into()))?;

    let paren_end = matching_paren_end(sql, paren_start)
        .ok_or_else(|| LiteError::Query("unmatched parenthesis".into()))?;
    Ok(&sql[paren_start + 1..paren_end])
}

/// Find the byte length of `GENERATED [ALWAYS] AS (...)` starting at index 0.
pub(super) fn find_generated_span(s: &str) -> Result<usize, LiteError> {
    let bytes = s.as_bytes();
    let mut i = "GENERATED".len();
    while i < bytes.len() && bytes[i].is_ascii_whitespace() {
        i += 1;
    }
    if keyword_matches_at(s, i, "ALWAYS") {
        i += "ALWAYS".len();
        while i < bytes.len() && bytes[i].is_ascii_whitespace() {
            i += 1;
        }
    }
    if !(i + 2 <= bytes.len()
        && s.is_char_boundary(i)
        && s.is_char_boundary(i + 2)
        && s[i..i + 2].eq_ignore_ascii_case("AS")
        && bytes
            .get(i + 2)
            .is_some_and(|b| b.is_ascii_whitespace() || *b == b'('))
    {
        return Err(LiteError::BadRequest {
            detail: format!("malformed GENERATED clause near '{s}'"),
        });
    }
    i += 2;
    while i < bytes.len() && bytes[i].is_ascii_whitespace() {
        i += 1;
    }
    if bytes.get(i) != Some(&b'(') {
        return Err(LiteError::BadRequest {
            detail: format!("expected '(' after GENERATED AS near '{s}'"),
        });
    }
    let paren_end = matching_paren_end(s, i).ok_or_else(|| LiteError::BadRequest {
        detail: "unmatched parenthesis in GENERATED clause".into(),
    })?;
    Ok(paren_end + 1)
}

/// Validate tokens following the closing `)` of a `GENERATED ... (...)` clause.
pub(super) fn validate_generated_trailing(trailing: &str) -> Result<(), LiteError> {
    let mut tokens = trailing.split_whitespace().peekable();
    let mut seen_kind = false;
    let mut seen_not_null = false;
    let mut seen_pk = false;
    while let Some(tok) = tokens.next() {
        if tok.eq_ignore_ascii_case("STORED") || tok.eq_ignore_ascii_case("VIRTUAL") {
            if seen_kind {
                return Err(LiteError::BadRequest {
                    detail: format!(
                        "duplicate or conflicting generated column storage modifier near '{tok}'"
                    ),
                });
            }
            seen_kind = true;
        } else if tok.eq_ignore_ascii_case("NOT")
            && tokens
                .peek()
                .is_some_and(|next| next.eq_ignore_ascii_case("NULL"))
        {
            if seen_not_null {
                return Err(LiteError::BadRequest {
                    detail: "duplicate NOT NULL modifier on generated column".into(),
                });
            }
            seen_not_null = true;
            tokens.next();
        } else if tok.eq_ignore_ascii_case("PRIMARY")
            && tokens
                .peek()
                .is_some_and(|next| next.eq_ignore_ascii_case("KEY"))
        {
            if seen_pk {
                return Err(LiteError::BadRequest {
                    detail: "duplicate PRIMARY KEY modifier on generated column".into(),
                });
            }
            seen_pk = true;
            tokens.next();
        } else {
            return Err(LiteError::BadRequest {
                detail: format!("unexpected token '{tok}' after GENERATED clause"),
            });
        }
    }
    Ok(())
}
