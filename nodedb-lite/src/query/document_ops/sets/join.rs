// SPDX-License-Identifier: Apache-2.0
use super::{DocumentJoin, UpdateValue, read_documents};
use crate::engine::fts::coordinator::TextMutationPermit;
use crate::error::LiteError;
use crate::query::assignments::{joined_row, literal_updates, resolve_updates};
use crate::query::document_ops::unit::{
    self, DocumentMutation, DocumentTarget, DocumentWriteOptions,
};
use crate::query::engine::LiteQueryEngine;
use crate::query::query_ops::joins::common::encoded_join_key;
use crate::query::scan_filter_convert::decode_scan_filters;
use crate::storage::engine::StorageEngine;
use nodedb_query::scan_filter::ScanFilter;
use nodedb_types::{SystemTimeScope, Value, result::QueryResult};
use std::collections::HashMap;

pub async fn update_from_join<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    target_collection: &str,
    source_collection: &str,
    source_alias: &str,
    target_join_col: &str,
    source_join_col: &str,
    updates: &[(String, UpdateValue)],
) -> Result<QueryResult, LiteError> {
    update_from_join_coordinated(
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
        updates,
    )
    .await
}

pub(crate) async fn update_from_join_coordinated<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    permit: Option<&TextMutationPermit>,
    join: DocumentJoin<'_>,
    updates: &[(String, UpdateValue)],
) -> Result<QueryResult, LiteError> {
    update_from_join_with_options(
        engine,
        permit,
        join,
        updates,
        &[],
        DocumentWriteOptions::local("UPDATE"),
    )
    .await
}

pub(crate) async fn update_from_join_with_options<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    permit: Option<&TextMutationPermit>,
    join: DocumentJoin<'_>,
    updates: &[(String, UpdateValue)],
    target_filters: &[u8],
    options: DocumentWriteOptions<'_>,
) -> Result<QueryResult, LiteError> {
    if let Some(permit) = permit {
        return update_from_join_admitted(engine, permit, join, updates, target_filters, options)
            .await;
    }
    let guard = engine.fts_state.admit_mutation().await?;
    let result = update_from_join_admitted(
        engine,
        guard.permit(),
        join,
        updates,
        target_filters,
        options,
    )
    .await;
    guard.finish(result)
}

async fn update_from_join_admitted<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    permit: &TextMutationPermit,
    join: DocumentJoin<'_>,
    updates: &[(String, UpdateValue)],
    target_filters: &[u8],
    options: DocumentWriteOptions<'_>,
) -> Result<QueryResult, LiteError> {
    let sources = read_documents(engine, join.source_collection, join.source_time).await?;
    let targets = read_documents(engine, join.target_collection, join.target_time).await?;
    let mutations = plan_join_rows(
        engine,
        JoinRows {
            join,
            targets: &targets,
            sources: &sources
                .into_iter()
                .map(|(_, fields)| fields)
                .collect::<Vec<_>>(),
            updates,
            target_filters,
        },
    )?;
    unit::execute_admitted(engine, permit, join.target_collection, mutations, options).await
}

pub(crate) struct JoinRows<'a> {
    pub join: DocumentJoin<'a>,
    pub targets: &'a [(DocumentTarget, HashMap<String, Value>)],
    pub sources: &'a [HashMap<String, Value>],
    pub updates: &'a [(String, UpdateValue)],
    pub target_filters: &'a [u8],
}

pub(crate) fn plan_join_rows<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    request: JoinRows<'_>,
) -> Result<Vec<DocumentMutation>, LiteError> {
    let JoinRows {
        join,
        targets,
        sources,
        updates,
        target_filters,
    } = request;

    let source_keys = [join.source_join_col.to_owned()];
    let target_keys = [join.target_join_col.to_owned()];
    let mut source_index = HashMap::new();
    for source in sources {
        if let Some(key) = encoded_join_key(source, &source_keys)? {
            source_index.insert(key, source);
        }
    }
    let filters = decode_scan_filters(target_filters)?;
    let crs = engine.crs_context();
    let mut mutations = Vec::new();
    for (id, target) in targets {
        if !ScanFilter::all_match_value(&filters, &Value::Object(target.clone()), &crs)? {
            continue;
        }
        let Some(key) = encoded_join_key(target, &target_keys)? else {
            continue;
        };
        let Some(source) = source_index.get(&key) else {
            continue;
        };
        let row = Value::Object(joined_row(target, source, join.source_alias));
        let updates = literal_updates(resolve_updates(updates, &row, &crs)?)?;
        mutations.push(DocumentMutation::Update {
            id: id.clone(),
            updates,
            valid_time: Default::default(),
        });
    }
    Ok(mutations)
}

#[cfg(test)]
mod tests {
    use crate::NodeDbLite;
    use crate::PagedbStorageMem;

    async fn make_db() -> std::sync::Arc<NodeDbLite<PagedbStorageMem>> {
        let storage = PagedbStorageMem::open_in_memory().await.unwrap();
        NodeDbLite::open(storage).await.unwrap()
    }

    /// update_from_join on two empty collections returns 0 rows_affected without error.
    #[tokio::test]
    async fn update_from_join_empty_collections() {
        let db = make_db().await;
        let result = super::update_from_join(
            &db.query_engine,
            "target_ufj",
            "source_ufj",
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
    async fn update_from_join_borrows_existing_admission() -> Result<(), Box<dyn std::error::Error>>
    {
        use nodedb_types::value::Value;
        let db = make_db().await;
        for collection in ["source", "target"] {
            let bytes =
                zerompk::to_msgpack_vec(&Value::Object(std::collections::HashMap::from([
                    ("id".into(), Value::String("one".into())),
                    ("body".into(), Value::String("original".into())),
                ])))?;
            crate::query::document_ops::writes::point_put(
                &db.query_engine,
                collection,
                "one",
                &bytes,
            )
            .await?;
        }
        let updates = vec![(
            "body".into(),
            super::super::UpdateValue::Literal(zerompk::to_msgpack_vec(&Value::String(
                "joined".into(),
            ))?),
        )];
        let guard = db.query_engine.fts_state.admit_mutation().await.unwrap();
        let result = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            super::update_from_join_coordinated(
                &db.query_engine,
                Some(guard.permit()),
                super::DocumentJoin {
                    target_collection: "target",
                    source_collection: "source",
                    source_alias: "s",
                    target_join_col: "id",
                    source_join_col: "id",
                    source_time: nodedb_types::SystemTimeScope::Current,
                    target_time: nodedb_types::SystemTimeScope::Current,
                },
                &updates,
            ),
        )
        .await?;
        let result = guard.finish(result)?;
        assert_eq!(result.rows_affected, 1);
        let fields =
            super::super::source::fetch_document_value(&db.query_engine, "target", "one").await?;
        assert_eq!(fields.get("body"), Some(&Value::String("joined".into())));
        Ok(())
    }

    /// An assignment reads target fields by name and source fields as
    /// `"<alias>.<field>"`, the shape Origin's plan conversion qualifies to.
    #[tokio::test]
    async fn update_from_join_evaluates_target_and_source_columns()
    -> Result<(), Box<dyn std::error::Error>> {
        use nodedb_query::expr::SqlExpr as QExpr;
        use nodedb_query::expr::types::BinaryOp;
        use nodedb_types::value::Value;
        let db = make_db().await;
        for (collection, qty) in [("stock_src", 5), ("stock_dst", 2)] {
            let bytes =
                zerompk::to_msgpack_vec(&Value::Object(std::collections::HashMap::from([
                    ("id".into(), Value::String("one".into())),
                    ("qty".into(), Value::Integer(qty)),
                ])))?;
            crate::query::document_ops::writes::point_put(
                &db.query_engine,
                collection,
                "one",
                &bytes,
            )
            .await?;
        }
        let updates = vec![(
            "qty".into(),
            super::super::UpdateValue::Expr(QExpr::BinaryOp {
                left: Box::new(QExpr::Column("qty".into())),
                op: BinaryOp::Add,
                right: Box::new(QExpr::BinaryOp {
                    left: Box::new(QExpr::Column("s.qty".into())),
                    op: BinaryOp::Mul,
                    right: Box::new(QExpr::Literal(Value::Integer(2))),
                }),
            }),
        )];
        let result = super::update_from_join(
            &db.query_engine,
            "stock_dst",
            "stock_src",
            "s",
            "id",
            "id",
            &updates,
        )
        .await?;
        assert_eq!(result.rows_affected, 1);
        let fields =
            super::super::source::fetch_document_value(&db.query_engine, "stock_dst", "one")
                .await?;
        assert_eq!(fields.get("qty"), Some(&Value::Integer(12)));
        Ok(())
    }
}
