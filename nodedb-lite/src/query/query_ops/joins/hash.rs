// SPDX-License-Identifier: Apache-2.0
//! HashJoin implementation for Lite.
//!
//! Supports Inner/Left/Right/Full/Semi/Anti join types, the null-aware
//! anti join of `NOT IN` and its correlated form, and the scalar cross and
//! scalar left joins. Post-join filters and projection are applied after
//! the join.

use nodedb_types::SystemTimeScope;
use nodedb_types::result::QueryResult;

use crate::error::LiteError;
use crate::query::engine::LiteQueryEngine;
use crate::storage::engine::StorageEngine;

use super::common::scan_collection_with_columns;

use super::spec::{CollectionSide, JoinSpec};

pub async fn execute_hash_join<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    left: CollectionSide<'_>,
    right: CollectionSide<'_>,
    spec: &JoinSpec<'_>,
) -> Result<QueryResult, LiteError> {
    // A hash join carries no system-time scope: it reads current rows.
    let (left_columns, left_rows) =
        scan_collection_with_columns(engine, left.collection, SystemTimeScope::Current).await?;
    let (right_columns, right_rows) =
        scan_collection_with_columns(engine, right.collection, SystemTimeScope::Current).await?;

    let spec = JoinSpec {
        left_columns: if spec.left_columns.is_empty() {
            &left_columns
        } else {
            spec.left_columns
        },
        right_columns: if spec.right_columns.is_empty() {
            &right_columns
        } else {
            spec.right_columns
        },
        ..*spec
    };
    super::emission::execute(
        left_rows,
        right_rows,
        right.alias,
        left.alias,
        &spec,
        &engine.crs_context(),
    )
}

#[cfg(test)]
mod tests {
    use super::super::common::hash_join;
    use nodedb_types::value::Value;
    use std::collections::HashMap;

    fn row(fields: &[(&str, Value)]) -> HashMap<String, Value> {
        fields
            .iter()
            .map(|(k, v)| (k.to_string(), v.clone()))
            .collect()
    }

    #[test]
    fn inner_join() {
        let left = vec![
            row(&[
                ("id", Value::Integer(1)),
                ("name", Value::String("Alice".into())),
            ]),
            row(&[
                ("id", Value::Integer(2)),
                ("name", Value::String("Bob".into())),
            ]),
        ];
        let right = vec![
            row(&[
                ("user_id", Value::Integer(1)),
                ("score", Value::Integer(90)),
            ]),
            row(&[
                ("user_id", Value::Integer(3)),
                ("score", Value::Integer(80)),
            ]),
        ];
        let result = hash_join(
            right,
            left,
            &["user_id".into()],
            &["id".into()],
            "inner",
            None,
            usize::MAX,
        )
        .expect("join");
        assert_eq!(result.len(), 1);
        assert_eq!(result[0]["name"], Value::String("Alice".into()));
    }

    #[test]
    fn left_join_preserves_unmatched() {
        let left = vec![
            row(&[("id", Value::Integer(1))]),
            row(&[("id", Value::Integer(99))]),
        ];
        let right = vec![row(&[
            ("user_id", Value::Integer(1)),
            ("val", Value::Integer(10)),
        ])];
        let result = hash_join(
            right,
            left,
            &["user_id".into()],
            &["id".into()],
            "left",
            None,
            usize::MAX,
        )
        .expect("join");
        assert_eq!(result.len(), 2);
    }

    #[test]
    fn semi_join() {
        let left = vec![
            row(&[("id", Value::Integer(1))]),
            row(&[("id", Value::Integer(2))]),
        ];
        let right = vec![row(&[("user_id", Value::Integer(1))])];
        let result = hash_join(
            right,
            left,
            &["user_id".into()],
            &["id".into()],
            "semi",
            None,
            usize::MAX,
        )
        .expect("join");
        assert_eq!(result.len(), 1);
        assert!(result[0].contains_key("id"));
        // Semi join must not include right-side columns.
        assert!(!result[0].contains_key("user_id"));
    }

    /// `id NOT IN (SELECT user_id ...)`: a NULL in the subquery keeps no
    /// row, a NULL outer key is kept only over an empty subquery.
    #[test]
    fn null_aware_anti_join_follows_not_in() {
        let left = vec![
            row(&[("id", Value::Integer(1))]),
            row(&[("id", Value::Integer(2))]),
            row(&[("id", Value::Null)]),
        ];
        let run = |right: Vec<HashMap<String, Value>>| {
            hash_join(
                right,
                left.clone(),
                &["user_id".into()],
                &["id".into()],
                "anti_null_aware",
                None,
                usize::MAX,
            )
            .expect("join")
        };
        let kept = run(vec![row(&[("user_id", Value::Integer(1))])]);
        assert_eq!(kept, vec![row(&[("id", Value::Integer(2))])]);
        let with_null = run(vec![
            row(&[("user_id", Value::Integer(1))]),
            row(&[("user_id", Value::Null)]),
        ]);
        assert!(with_null.is_empty());
        assert_eq!(run(Vec::new()).len(), 3);
    }
}
