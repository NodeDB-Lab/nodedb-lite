// SPDX-License-Identifier: Apache-2.0
//! SQL vector-primary insert statement lowering.

use super::identity::{key_column, row_identity, rows_affected};
use crate::error::LiteError;
use crate::query::document_ops::unit::DocumentWriteOptions;
use crate::query::engine::LiteQueryEngine;
use crate::query::physical_visitor::vector_direct::statement::VectorStatement;
use crate::query::physical_visitor::vector_direct::{DirectWriteArgs, vector_direct_mutation};
use crate::query::visitor::adapter::LiteFut;
use crate::query::visitor::dml::convert_assignments;
use crate::storage::engine::StorageEngine;
use nodedb_physical::physical_plan::VectorDirectWriteIntent;
use nodedb_sql::{VectorPrimaryInsertVisitArgs, types::plan::VectorPrimaryInsertIntent};
use nodedb_types::Surrogate;

pub(in crate::query::visitor) fn lower_vector_primary_insert<'a, S: StorageEngine + 'a>(
    engine: &'a LiteQueryEngine<S>,
    permit: &'a crate::engine::fts::coordinator::TextMutationPermit,
    args: VectorPrimaryInsertVisitArgs<'_>,
) -> Result<LiteFut<'a>, LiteError> {
    let returning = args.returning.cloned();
    let on_conflict_updates = convert_assignments(args.on_conflict_updates)?;
    let intent = match args.intent {
        VectorPrimaryInsertIntent::Insert => VectorDirectWriteIntent::Insert,
        VectorPrimaryInsertIntent::InsertIfAbsent => VectorDirectWriteIntent::InsertIfAbsent,
        VectorPrimaryInsertIntent::Upsert => VectorDirectWriteIntent::Upsert,
    };
    let command =
        if matches!(intent, VectorDirectWriteIntent::Upsert) && on_conflict_updates.is_empty() {
            "UPSERT"
        } else {
            "INSERT"
        };
    let collection = args.collection.to_owned();
    let field = args.field.to_owned();
    let writes = args
        .rows
        .iter()
        .map(|row| {
            let (pk_bytes, payload) = row_identity(row, key_column(args.primary_key))?;
            Ok(DirectWriteArgs {
                collection: args.collection.into(),
                field: args.field.into(),
                surrogate: Surrogate::ZERO,
                pk_bytes,
                vector: row.vector.clone(),
                payload,
                quantization: args.quantization,
                storage_dtype: args.storage_dtype,
                intent,
                on_conflict_updates: on_conflict_updates.clone(),
            })
        })
        .collect::<Result<Vec<_>, LiteError>>()?;
    Ok(Box::pin(async move {
        let result = vector_direct_mutation(
            engine,
            Some(permit),
            collection,
            field,
            VectorStatement::Write(writes),
            DocumentWriteOptions::sql(command, returning.as_ref()),
        )
        .await?;
        if returning.is_some() {
            Ok(result)
        } else {
            Ok(rows_affected(result.rows_affected, command))
        }
    }))
}

#[cfg(test)]
mod tests {
    use super::super::identity::support::*;
    use super::*;
    use crate::query::engine::test_engine;
    use nodedb_sql::types::plan::VectorPrimaryRow;
    use nodedb_sql::types_expr::SqlExpr;
    use nodedb_sql::types_expr::SqlValue;
    use nodedb_types::value::Value;
    #[tokio::test]
    async fn insert_stores_payload_on_the_row() {
        let engine = test_engine().await;
        let rows = vec![row(
            "a",
            vec![0.1, 0.2],
            &[("tier", SqlValue::String("gold".into()))],
        )];
        let qr = insert(&engine, &rows, VectorPrimaryInsertIntent::Insert, &[])
            .await
            .expect("insert");
        assert_eq!(qr.rows_affected, 1);
        assert_eq!(
            stored_field(&engine, "a", "tier"),
            Some(Value::String("gold".into()))
        );
        assert_eq!(
            stored_field(&engine, "a", "id"),
            Some(Value::String("a".into()))
        );
        assert_eq!(live_nodes(&engine), 1);
    }

    #[tokio::test]
    async fn multiple_rows_get_one_node_each() {
        let engine = test_engine().await;
        let rows: Vec<VectorPrimaryRow> = (1..=3)
            .map(|i| row(&format!("r{i}"), vec![i as f32 * 0.1, i as f32 * 0.2], &[]))
            .collect();
        let qr = insert(&engine, &rows, VectorPrimaryInsertIntent::Insert, &[])
            .await
            .expect("insert");
        assert_eq!(qr.rows_affected, 3);
        assert_eq!(live_nodes(&engine), 3);
    }

    #[tokio::test]
    async fn upsert_on_existing_key_leaves_one_live_node() {
        let engine = test_engine().await;
        let first = vec![row("a", vec![0.1, 0.2], &[("n", SqlValue::Int(1))])];
        insert(&engine, &first, VectorPrimaryInsertIntent::Upsert, &[])
            .await
            .expect("first");
        let second = vec![row("a", vec![0.9, 0.8], &[("n", SqlValue::Int(2))])];
        let qr = insert(&engine, &second, VectorPrimaryInsertIntent::Upsert, &[])
            .await
            .expect("second");
        assert_eq!(qr.rows_affected, 1);
        assert_eq!(live_nodes(&engine), 1, "the old node is tombstoned");
        assert_eq!(stored_field(&engine, "a", "n"), Some(Value::Integer(2)));
    }

    #[tokio::test]
    async fn upsert_with_conflict_updates_patches_the_stored_row() {
        let engine = test_engine().await;
        let first = vec![row(
            "a",
            vec![0.1, 0.2],
            &[
                ("n", SqlValue::Int(1)),
                ("keep", SqlValue::String("x".into())),
            ],
        )];
        insert(&engine, &first, VectorPrimaryInsertIntent::Upsert, &[])
            .await
            .expect("first");
        let patch = vec![("n".to_string(), SqlExpr::Literal(SqlValue::Int(7)))];
        let second = vec![row("a", vec![0.3, 0.4], &[("n", SqlValue::Int(2))])];
        insert(&engine, &second, VectorPrimaryInsertIntent::Upsert, &patch)
            .await
            .expect("second");
        assert_eq!(stored_field(&engine, "a", "n"), Some(Value::Integer(7)));
        assert_eq!(
            stored_field(&engine, "a", "keep"),
            Some(Value::String("x".into())),
            "a patch keeps the columns it does not name"
        );
        assert_eq!(live_nodes(&engine), 1);
    }

    #[tokio::test]
    async fn direct_insert_on_existing_key_is_a_unique_violation() {
        let engine = test_engine().await;
        let rows = vec![row("a", vec![0.1, 0.2], &[])];
        insert(&engine, &rows, VectorPrimaryInsertIntent::Insert, &[])
            .await
            .expect("first");
        let err = insert(&engine, &rows, VectorPrimaryInsertIntent::Insert, &[])
            .await
            .expect_err("duplicate");
        assert!(matches!(err, LiteError::UniqueViolation { .. }), "{err}");
        assert_eq!(live_nodes(&engine), 1);
    }

    #[tokio::test]
    async fn insert_if_absent_on_existing_key_reports_zero() {
        let engine = test_engine().await;
        let rows = vec![row("a", vec![0.1, 0.2], &[("n", SqlValue::Int(1))])];
        insert(&engine, &rows, VectorPrimaryInsertIntent::Insert, &[])
            .await
            .expect("first");
        let again = vec![row("a", vec![0.5, 0.5], &[("n", SqlValue::Int(2))])];
        let qr = insert(
            &engine,
            &again,
            VectorPrimaryInsertIntent::InsertIfAbsent,
            &[],
        )
        .await
        .expect("if absent");
        assert_eq!(qr.rows_affected, 0);
        assert_eq!(stored_field(&engine, "a", "n"), Some(Value::Integer(1)));
        assert_eq!(live_nodes(&engine), 1);
    }
}
