// SPDX-License-Identifier: Apache-2.0
//! Direct document statements use the common prepared mutation unit.

use crate::engine::fts::coordinator::TextMutationPermit;
use crate::error::LiteError;
use crate::query::assignments::convert_typed_assignments;
use crate::query::document_ops::unit::{
    self, DocumentMutation, DocumentTarget, DocumentWriteOptions,
};
use crate::query::engine::LiteQueryEngine;
use crate::storage::engine::StorageEngine;
use nodedb_sql::types::{ResolvedReturning, SqlValue, filter::Filter};
use nodedb_types::result::QueryResult;

pub(crate) async fn selected_targets<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    permit: &TextMutationPermit,
    collection: &str,
    filters: &[Filter],
    keys: &[SqlValue],
) -> Result<Vec<DocumentTarget>, LiteError> {
    // A block's WHERE reads the rows the block wrote.
    let block = engine.txn_blocks.block_for(permit);
    if let Some(schema) = engine.strict.schema(collection) {
        let pk = schema
            .columns
            .iter()
            .filter(|column| column.primary_key)
            .collect::<Vec<_>>();
        // The keys stand for the whole WHERE. `key = NULL` is unknown for
        // every row, so a NULL key names none, and keys that are all NULL
        // target no row.
        let named = if pk.len() == 1 {
            keys.iter()
                .filter(|value| !matches!(value, SqlValue::Null))
                .map(|value| crate::query::coerce::coerce_sql_value(value, &pk[0].column_type))
                .collect::<Result<Vec<_>, _>>()?
        } else {
            Vec::new()
        };
        if pk.len() == 1 && !keys.is_empty() && named.is_empty() {
            return Ok(Vec::new());
        }
        let staged = match &block {
            Some(block) => {
                block
                    .strict_rows(engine.storage.as_ref(), collection)
                    .await?
            }
            None => None,
        };
        return crate::query::dml_targets::strict_targets_in(
            engine, collection, filters, named, staged,
        )
        .await
        .map(|keys| keys.into_iter().map(DocumentTarget::StrictKey).collect());
    }
    let own_writes = crate::query::txn::view::staged(block.as_deref(), collection)?;
    crate::query::dml_targets::document_targets(
        engine,
        collection,
        filters,
        keys,
        own_writes.as_ref(),
    )
    .await
    .map(|ids| ids.into_iter().map(Into::into).collect())
}

pub(crate) struct DirectUpdate<'a> {
    pub collection: &'a str,
    pub assignments: &'a [(String, nodedb_sql::types_expr::SqlExpr)],
    /// The valid-time change a document update makes to each row. A
    /// columnar update carries its change in `assignments`.
    pub valid_time: nodedb_physical::physical_plan::ValidTimeChange,
    pub filters: &'a [Filter],
    pub keys: &'a [SqlValue],
    pub returning: Option<&'a ResolvedReturning>,
}

pub(crate) async fn update<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    permit: &TextMutationPermit,
    request: DirectUpdate<'_>,
) -> Result<QueryResult, LiteError> {
    let columns = engine
        .strict
        .schema(request.collection)
        .map(|schema| schema.columns)
        .unwrap_or_default();
    let updates = convert_typed_assignments(request.assignments, &columns)?;
    // An assignment to a generated column refuses the statement, whether or
    // not a row matches it.
    engine
        .refuse_assigned_generated(
            request.collection,
            updates.iter().map(|(name, _)| name.as_str()),
        )
        .await?;
    let mutations = selected_targets(
        engine,
        permit,
        request.collection,
        request.filters,
        request.keys,
    )
    .await?
    .into_iter()
    .map(|id| DocumentMutation::Update {
        id,
        updates: updates.clone(),
        valid_time: request.valid_time,
    })
    .collect();
    let write_check = engine.rls_write_check(request.collection, crate::auth::RlsOp::Update)?;
    unit::execute_admitted(
        engine,
        permit,
        request.collection,
        mutations,
        DocumentWriteOptions::sql_with_rls("UPDATE", request.returning, &write_check),
    )
    .await
}

pub(crate) async fn delete<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    permit: &TextMutationPermit,
    collection: &str,
    filters: &[Filter],
    keys: &[SqlValue],
    returning: Option<&ResolvedReturning>,
) -> Result<QueryResult, LiteError> {
    let mutations = selected_targets(engine, permit, collection, filters, keys)
        .await?
        .into_iter()
        .map(|id| DocumentMutation::Delete { id })
        .collect();
    let write_check = engine.rls_write_check(collection, crate::auth::RlsOp::Delete)?;
    unit::execute_admitted(
        engine,
        permit,
        collection,
        mutations,
        DocumentWriteOptions::sql_with_rls("DELETE", returning, &write_check),
    )
    .await
}

#[cfg(test)]
mod tests {
    use crate::query::engine::test_engine;
    use nodedb_types::Value;
    use nodedb_types::columnar::{ColumnDef, ColumnType, StrictSchema};

    #[tokio::test]
    async fn returning_observes_coercion_defaults_and_generated_values() {
        let engine = test_engine().await;
        let mut generated = ColumnDef::required("twice", ColumnType::Int64);
        generated.generated_expr = Some("n * 2".into());
        generated.generated_deps = vec!["n".into()];
        engine
            .strict
            .create_collection(
                "typed",
                StrictSchema::new(vec![
                    ColumnDef::required("key", ColumnType::Int64).with_primary_key(),
                    ColumnDef::required("owner", ColumnType::String).with_default("'alice'"),
                    ColumnDef::required("n", ColumnType::Int64).with_default("4"),
                    generated,
                ])
                .expect("schema"),
            )
            .await
            .expect("collection");
        let inserted = engine.execute_sql(
            "INSERT INTO typed (key, n) VALUES (1, '6'), (2, '8') RETURNING key, owner, twice + 1 AS next"
        ).await.expect("prepared returning");
        assert_eq!(inserted.columns, ["key", "owner", "next"]);
        assert_eq!(
            inserted.rows,
            vec![
                vec![
                    Value::Integer(1),
                    Value::String("alice".into()),
                    Value::Integer(13)
                ],
                vec![
                    Value::Integer(2),
                    Value::String("alice".into()),
                    Value::Integer(17)
                ],
            ]
        );
        let updated = engine
            .execute_sql("UPDATE typed SET n = n + 1 RETURNING twice")
            .await
            .expect("update returning");
        assert_eq!(
            updated.rows,
            vec![vec![Value::Integer(14)], vec![Value::Integer(18)]]
        );
    }

    #[tokio::test]
    async fn late_returning_expression_error_keeps_all_rows_absent() {
        let engine = test_engine().await;
        engine
            .execute_sql("CREATE COLLECTION docs")
            .await
            .expect("collection");
        let result = engine.execute_sql(
            "INSERT INTO docs (id, denominator) VALUES ('a', 2), ('b', 0) RETURNING 10 / denominator AS ratio"
        ).await;
        assert!(result.is_err());
        assert!(
            engine
                .crdt
                .lock()
                .expect("crdt")
                .list_ids("docs")
                .is_empty()
        );
    }
}
