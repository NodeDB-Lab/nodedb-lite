// SPDX-License-Identifier: Apache-2.0

//! Quote- and parenthesis-aware lexer helpers for local RLS predicates.

#[derive(Default)]
struct ScanState {
    depth: usize,
    quote: Option<u8>,
}

impl ScanState {
    /// Advance across `bytes[i]`, returning the next index to inspect and
    /// whether the current byte was at top level outside any quotes.
    fn step(&mut self, bytes: &[u8], i: usize) -> (usize, bool) {
        let b = bytes[i];
        if let Some(q) = self.quote {
            if b == q {
                if i + 1 < bytes.len() && bytes[i + 1] == q {
                    return (i + 2, false);
                }
                self.quote = None;
            }
            return (i + 1, false);
        }
        if b == b'\'' || b == b'"' {
            self.quote = Some(b);
            return (i + 1, false);
        }
        if b == b'(' {
            self.depth += 1;
            return (i + 1, false);
        }
        if b == b')' {
            self.depth = self.depth.saturating_sub(1);
            return (i + 1, false);
        }
        (i + 1, self.depth == 0)
    }
}

pub(super) fn strip_outer_parens(mut s: &str) -> &str {
    loop {
        s = s.trim();
        if !(s.starts_with('(') && s.ends_with(')')) {
            return s;
        }
        let bytes = s.as_bytes();
        let mut state = ScanState::default();
        let mut closes_at_end = true;
        let mut i = 0usize;
        while i < bytes.len() {
            let (next, _) = state.step(bytes, i);
            if state.quote.is_none() && state.depth == 0 && next < bytes.len() {
                closes_at_end = false;
                break;
            }
            i = next;
        }
        if closes_at_end && state.depth == 0 && state.quote.is_none() {
            s = &s[1..s.len() - 1];
        } else {
            return s;
        }
    }
}

fn is_word_boundary(bytes: &[u8], idx: usize) -> bool {
    if idx >= bytes.len() {
        return true;
    }
    let b = bytes[idx];
    !(b.is_ascii_alphanumeric() || b == b'_' || b == b'.' || b == b'$')
}

fn matches_kw_at(bytes: &[u8], pos: usize, kw: &str) -> bool {
    let kb = kw.as_bytes();
    if pos + kb.len() > bytes.len() {
        return false;
    }
    let before_ok = pos == 0 || is_word_boundary(bytes, pos - 1);
    let after_ok = is_word_boundary(bytes, pos + kb.len());
    before_ok && after_ok && bytes[pos..pos + kb.len()].eq_ignore_ascii_case(kb)
}

pub(super) fn split_top_level_kw<'a>(s: &'a str, kw: &str) -> Vec<&'a str> {
    let bytes = s.as_bytes();
    let mut state = ScanState::default();
    let mut parts = Vec::new();
    let mut start = 0usize;
    let mut i = 0usize;
    while i < bytes.len() {
        let (next, top) = state.step(bytes, i);
        if top && matches_kw_at(bytes, i, kw) {
            parts.push(s[start..i].trim());
            i += kw.len();
            start = i;
            continue;
        }
        i = next;
    }
    parts.push(s[start..].trim());
    parts
}

pub(super) fn split_once_top_level_kw<'a>(s: &'a str, kw: &str) -> Option<(&'a str, &'a str)> {
    let parts = split_top_level_kw(s, kw);
    (parts.len() == 2).then(|| (parts[0], parts[1]))
}

pub(super) fn split_once_top_level_sym<'a>(s: &'a str, sym: &str) -> Option<(&'a str, &'a str)> {
    let bytes = s.as_bytes();
    let sb = sym.as_bytes();
    let mut state = ScanState::default();
    let mut i = 0usize;
    while i < bytes.len() {
        let (next, top) = state.step(bytes, i);
        if top && i + sb.len() <= bytes.len() && &bytes[i..i + sb.len()] == sb {
            if sym == "="
                && ((i > 0 && matches!(bytes[i - 1], b'!' | b'<' | b'>'))
                    || bytes.get(i + 1) == Some(&b'='))
            {
                i = next;
                continue;
            }
            if (sym == "<" || sym == ">") && bytes.get(i + 1) == Some(&b'=') {
                i = next;
                continue;
            }
            if sym == "<" && bytes.get(i + 1) == Some(&b'>') {
                i = next;
                continue;
            }
            return Some((s[..i].trim(), s[i + sb.len()..].trim()));
        }
        i = next;
    }
    None
}

pub(super) fn split_top_level_char(s: &str, sep: char) -> Vec<&str> {
    let bytes = s.as_bytes();
    let mut state = ScanState::default();
    let mut parts = Vec::new();
    let mut start = 0usize;
    let mut i = 0usize;
    while i < bytes.len() {
        let (next, top) = state.step(bytes, i);
        if top && bytes[i] as char == sep {
            parts.push(&s[start..i]);
            start = i + 1;
        }
        i = next;
    }
    parts.push(&s[start..]);
    parts
}

pub(super) fn strip_leading_kw<'a>(s: &'a str, kw: &str) -> Option<&'a str> {
    let bytes = s.as_bytes();
    if bytes.len() > kw.len()
        && bytes[..kw.len()].eq_ignore_ascii_case(kw.as_bytes())
        && is_word_boundary(bytes, kw.len())
    {
        Some(s[kw.len()..].trim())
    } else {
        None
    }
}

pub(super) fn strip_trailing_kw<'a>(s: &'a str, kw: &str) -> Option<&'a str> {
    let bytes = s.as_bytes();
    if bytes.len() > kw.len() {
        let pos = bytes.len() - kw.len();
        if bytes[pos..].eq_ignore_ascii_case(kw.as_bytes())
            && is_word_boundary(bytes, pos.saturating_sub(1))
        {
            return Some(s[..pos].trim());
        }
    }
    None
}

pub(super) fn strip_fn_call<'a>(s: &'a str, name: &str) -> Option<&'a str> {
    if s.len() < name.len() + 2 || !s.ends_with(')') {
        return None;
    }
    let bytes = s.as_bytes();
    if !bytes[..name.len()].eq_ignore_ascii_case(name.as_bytes()) {
        return None;
    }
    let after_name = s[name.len()..].trim_start();
    if !after_name.starts_with('(') {
        return None;
    }
    let ab = after_name.as_bytes();
    let mut state = ScanState::default();
    let mut i = 0usize;
    while i < ab.len() {
        let (next, _) = state.step(ab, i);
        if state.quote.is_none() && state.depth == 0 && next < ab.len() {
            return None;
        }
        i = next;
    }
    (state.depth == 0 && state.quote.is_none()).then(|| &after_name[1..after_name.len() - 1])
}

pub(super) fn unquote_string(s: &str) -> Option<String> {
    let s = s.trim();
    if s.len() >= 2 && s.starts_with('\'') && s.ends_with('\'') {
        return Some(s[1..s.len() - 1].replace("''", "'"));
    }
    if s.len() >= 2 && s.starts_with('"') && s.ends_with('"') {
        return Some(s[1..s.len() - 1].replace("\"\"", "\""));
    }
    None
}

pub(super) fn is_field_ident(s: &str) -> bool {
    let mut chars = s.chars();
    let Some(first) = chars.next() else {
        return false;
    };
    if !(first.is_ascii_alphabetic() || first == '_') {
        return false;
    }
    chars.all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '.')
}
