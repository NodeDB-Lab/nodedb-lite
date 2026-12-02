// SPDX-License-Identifier: Apache-2.0

//! The source side of `UPDATE ... FROM` and `MERGE`, indexed by join key.
//! Both statements build their source here, so they agree on key equality
//! and duplicate handling.
//!
//! Join keys compare under the join match rule of
//! [`nodedb_query::join_match`]: the equality a WHERE `=` uses. `1`, `1.0`,
//! `'1'`, and `'1.0'` all match an integer `1`. `'1'` does not match
//! `'1.0'`. NULL matches nothing.

use std::cell::RefCell;
use std::collections::HashMap;

use nodedb_query::join_match::{JoinBuckets, MatchScratch};
use nodedb_types::Value;

use crate::error::LiteError;

/// The source rows of one statement, indexed by join key. A probe returns
/// a row's position in the slice the source was built from.
pub(in crate::query) struct JoinSource {
    statement: String,
    source_label: String,
    join_col: String,
    /// Each row's join key, by position. `None` when absent or NULL.
    keys: Vec<Option<Value>>,
    buckets: JoinBuckets,
    /// Match buffers every probe reuses.
    scratch: RefCell<MatchScratch>,
}

impl JoinSource {
    /// Index `rows` by `join_col`.
    ///
    /// Two rows with equal join keys are an error: each acts on the same
    /// target row, and which one wins depends on read order.
    pub(in crate::query) fn build(
        statement: &str,
        source_label: &str,
        join_col: &str,
        rows: &[HashMap<String, Value>],
    ) -> Result<Self, LiteError> {
        let mut source = Self {
            statement: statement.to_owned(),
            source_label: source_label.to_owned(),
            join_col: join_col.to_owned(),
            keys: Vec::with_capacity(rows.len()),
            buckets: JoinBuckets::default(),
            scratch: RefCell::default(),
        };
        for (index, row) in rows.iter().enumerate() {
            let key = row.get(join_col).filter(|value| !value.is_null()).cloned();
            if let Some(this_key) = key.as_ref() {
                if let Some(other) = source.single_match(this_key)? {
                    return Err(source.ambiguous(this_key, other));
                }
                source.buckets.insert(index, vec![this_key.clone()]);
            }
            source.keys.push(key);
        }
        Ok(source)
    }

    /// The position of the source row whose join key equals `target_key`,
    /// by the equality a WHERE `=` uses. `None` for an absent or NULL target
    /// key. A target key two source rows equal, such as `5` against `'5'`
    /// and `'5.0'`, is an error: the target row matches more than one
    /// source row.
    pub(in crate::query) fn probe(
        &self,
        target_key: Option<&Value>,
    ) -> Result<Option<usize>, LiteError> {
        match target_key.filter(|value| !value.is_null()) {
            Some(target) => self.single_match(target),
            None => Ok(None),
        }
    }

    /// The one indexed row whose key equals `key`. Two or more is an error.
    fn single_match(&self, key: &Value) -> Result<Option<usize>, LiteError> {
        let mut scratch = self.scratch.borrow_mut();
        self.buckets
            .matches_into(std::slice::from_ref(key), &mut scratch);
        match scratch.hits.as_slice() {
            [] => Ok(None),
            [one] => Ok(Some(*one)),
            [first, ..] => Err(self.ambiguous(key, *first)),
        }
    }

    /// The error for a key more than one source row equals.
    fn ambiguous(&self, key: &Value, other: usize) -> LiteError {
        let other_key = self
            .keys
            .get(other)
            .and_then(Option::as_ref)
            .map_or_else(String::new, ToString::to_string);
        LiteError::BadRequest {
            detail: format!(
                "{}: more than one row of source '{}' has {} = '{key}' (also '{other_key}'); \
                 each target row must match at most one source row",
                self.statement, self.source_label, self.join_col
            ),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn row(key: Value) -> HashMap<String, Value> {
        HashMap::from([("k".to_string(), key)])
    }

    fn text(s: &str) -> Value {
        Value::String(s.into())
    }

    fn source(keys: Vec<Value>) -> JoinSource {
        let rows: Vec<_> = keys.into_iter().map(row).collect();
        JoinSource::build("MERGE", "src", "k", &rows).expect("build source")
    }

    fn probe(source: &JoinSource, key: Value) -> Option<usize> {
        source.probe(Some(&key)).expect("one source row at most")
    }

    #[test]
    fn an_equal_key_matches() {
        let source = source(vec![text("abc"), Value::Integer(7)]);
        assert_eq!(probe(&source, text("abc")), Some(0));
        assert_eq!(probe(&source, Value::Integer(7)), Some(1));
        assert_eq!(probe(&source, text("abd")), None);
    }

    #[test]
    fn text_that_reads_as_a_number_matches_that_number() {
        let source = source(vec![text("5")]);
        assert_eq!(probe(&source, Value::Integer(5)), Some(0));
        assert_eq!(probe(&source, Value::Float(5.0)), Some(0));
    }

    #[test]
    fn two_strings_compare_as_text() {
        let source = source(vec![text("5")]);
        assert_eq!(probe(&source, text("5.0")), None);
    }

    #[test]
    fn null_matches_nothing() {
        let source = source(vec![Value::Null, text("5")]);
        assert_eq!(probe(&source, Value::Null), None);
        assert_eq!(source.probe(None).expect("probe"), None);
        let missing = vec![HashMap::from([("other".to_string(), Value::Integer(1))])];
        let source = JoinSource::build("MERGE", "src", "k", &missing).expect("build source");
        assert_eq!(probe(&source, Value::Integer(1)), None);
    }

    #[test]
    fn equal_keys_of_different_kinds_are_a_build_error() {
        let rows = vec![row(Value::Integer(1)), row(text("1.0"))];
        for statement in ["MERGE", "UPDATE ... FROM"] {
            match JoinSource::build(statement, "src", "k", &rows) {
                Err(LiteError::BadRequest { detail }) => {
                    assert!(detail.starts_with(statement), "{detail}");
                    assert!(detail.contains("'src'"), "{detail}");
                }
                Err(other) => panic!("expected a duplicate-key error, got {other:?}"),
                Ok(_) => panic!("expected a duplicate-key error, got a source"),
            }
        }
    }

    /// `5` equals both `'5'` and `'5.0'`, which differ from each other: a
    /// target key of `5` matches two source rows.
    #[test]
    fn a_target_key_two_source_rows_equal_is_an_error() {
        let source = source(vec![text("5"), text("5.0")]);
        assert!(matches!(
            source.probe(Some(&Value::Integer(5))),
            Err(LiteError::BadRequest { .. })
        ));
        assert_eq!(probe(&source, text("5")), Some(0));
        assert_eq!(probe(&source, text("5.0")), Some(1));
    }
}
