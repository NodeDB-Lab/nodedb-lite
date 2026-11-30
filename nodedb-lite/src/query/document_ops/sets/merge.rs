// SPDX-License-Identifier: Apache-2.0
use super::{DocumentJoin, MergeRows, plan_merge_rows, read_documents};
use crate::engine::fts::coordinator::TextMutationPermit;
use crate::error::LiteError;
use crate::query::document_ops::unit::{self, DocumentWriteOptions};
use crate::query::engine::LiteQueryEngine;
use crate::storage::engine::StorageEngine;
use nodedb_physical::physical_plan::document::merge_types::MergeClauseOp;
use nodedb_types::{SystemTimeScope, result::QueryResult};

pub async fn merge<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    target_collection: &str,
    source_collection: &str,
    source_alias: &str,
    target_join_col: &str,
    source_join_col: &str,
    clauses: &[MergeClauseOp],
) -> Result<QueryResult, LiteError> {
    merge_coordinated(
        engine,
        None,
        DocumentJoin {
            target_collection,
            source_collection,
            source_alias,
            target_join_col,
            source_join_col,
            source_time: SystemTimeScope::Current,
            target_time: SystemTimeScope::Current,
        },
        clauses,
    )
    .await
}

pub(crate) async fn merge_coordinated<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    permit: Option<&TextMutationPermit>,
    join: DocumentJoin<'_>,
    clauses: &[MergeClauseOp],
) -> Result<QueryResult, LiteError> {
    merge_with_options(
        engine,
        permit,
        join,
        clauses,
        DocumentWriteOptions::local("MERGE"),
    )
    .await
}

pub(crate) async fn merge_with_options<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    permit: Option<&TextMutationPermit>,
    join: DocumentJoin<'_>,
    clauses: &[MergeClauseOp],
    options: DocumentWriteOptions<'_>,
) -> Result<QueryResult, LiteError> {
    if let Some(permit) = permit {
        return merge_admitted(engine, permit, join, clauses, options).await;
    }
    let guard = engine.fts_state.admit_mutation().await?;
    let result = merge_admitted(engine, guard.permit(), join, clauses, options).await;
    guard.finish(result)
}

async fn merge_admitted<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    permit: &TextMutationPermit,
    join: DocumentJoin<'_>,
    clauses: &[MergeClauseOp],
    options: DocumentWriteOptions<'_>,
) -> Result<QueryResult, LiteError> {
    engine
        .field_rules(join.target_collection)
        .await?
        .refuse_merge_generated(clauses)?;
    let sources = read_documents(engine, join.source_collection, join.source_time)
        .await?
        .into_iter()
        .map(|(_, fields)| fields)
        .collect::<Vec<_>>();
    let targets = read_documents(engine, join.target_collection, join.target_time).await?;
    let mutations = plan_merge_rows(
        engine,
        MergeRows {
            targets: &targets,
            sources: &sources,
            source_alias: join.source_alias,
            target_join_col: join.target_join_col,
            source_join_col: join.source_join_col,
            clauses,
        },
    )?;
    unit::execute_admitted(engine, permit, join.target_collection, mutations, options).await
}

#[cfg(test)]
mod tests {
    use crate::NodeDbLite;
    use crate::PagedbStorageMem;

    async fn make_db() -> std::sync::Arc<NodeDbLite<PagedbStorageMem>> {
        let storage = PagedbStorageMem::open_in_memory().await.unwrap();
        NodeDbLite::open(storage).await.unwrap()
    }

    /// merge with no clauses and empty collections returns 0 rows_affected without error.
    #[tokio::test]
    async fn merge_empty_collections_no_clauses() {
        let db = make_db().await;
        let result = super::merge(
            &db.query_engine,
            "target_mg",
            "source_mg",
            "s",
            "tid",
            "sid",
            &[],
        )
        .await
        .unwrap();
        assert_eq!(result.rows_affected, 0);
    }

    #[tokio::test]
    async fn merge_nested_writes_share_admission() -> Result<(), Box<dyn std::error::Error>> {
        use crate::query::document_ops::writes::point_put;
        use nodedb_physical::physical_plan::document::merge_types::{
            MergeActionOp, MergeClauseKind, MergeClauseOp,
        };
        use nodedb_types::value::Value;
        let db = make_db().await;
        for (collection, id, key) in [
            ("target", "matched", "matched"),
            ("target", "removed", "removed"),
            ("source", "matched", "matched"),
            ("source", "inserted", "inserted"),
        ] {
            let bytes =
                zerompk::to_msgpack_vec(&Value::Object(std::collections::HashMap::from([
                    ("id".into(), Value::String(key.into())),
                    ("body".into(), Value::String("original".into())),
                ])))?;
            point_put(&db.query_engine, collection, id, &bytes).await?;
        }
        let literal = |text: &str| zerompk::to_msgpack_vec(&Value::String(text.into()));
        let clauses = vec![
            MergeClauseOp {
                kind: MergeClauseKind::Matched,
                extra_predicate: Vec::new(),
                action: MergeActionOp::Update {
                    updates: vec![(
                        "body".into(),
                        super::super::UpdateValue::Literal(literal("updated")?),
                    )],
                },
            },
            MergeClauseOp {
                kind: MergeClauseKind::NotMatchedBySource,
                extra_predicate: Vec::new(),
                action: MergeActionOp::Delete,
            },
            MergeClauseOp {
                kind: MergeClauseKind::NotMatched,
                extra_predicate: Vec::new(),
                action: MergeActionOp::Insert {
                    columns: vec!["id".into(), "body".into()],
                    values: vec![
                        super::super::UpdateValue::Literal(literal("inserted")?),
                        super::super::UpdateValue::Literal(literal("created")?),
                    ],
                },
            },
        ];
        let result = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            super::merge(
                &db.query_engine,
                "target",
                "source",
                "s",
                "id",
                "id",
                &clauses,
            ),
        )
        .await??;
        assert_eq!(result.rows_affected, 3);
        let crdt = db
            .query_engine
            .crdt
            .lock()
            .map_err(|_| crate::error::LiteError::LockPoisoned)?;
        assert!(!crdt.exists("target", "removed"));
        assert!(crdt.exists("target", "inserted"));
        let updated = crdt.read("target", "matched");
        drop(crdt);
        let Some(value) = updated else {
            return Err("matched document is absent".into());
        };
        let Ok(Value::Object(fields)) = crate::nodedb::convert::loro_value_to_value(&value) else {
            return Err("matched document excludes its field map".into());
        };
        assert_eq!(fields.get("body"), Some(&Value::String("updated".into())));
        Ok(())
    }
}
