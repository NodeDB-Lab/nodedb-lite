// SPDX-License-Identifier: Apache-2.0

use crate::engine::fts::coordinator::TextMutationPermit;
use crate::error::LiteError;
use crate::query::document_ops::unit::{self, DocumentMutation, DocumentWriteOptions};
use crate::query::engine::LiteQueryEngine;
use crate::storage::engine::StorageEngine;
use nodedb_types::result::QueryResult;

use super::UpdateValue;

/// Resolve insert/update conflicts inside the statement's private candidate.
pub async fn upsert<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    collection: &str,
    document_id: &str,
    value_bytes: &[u8],
    on_conflict_updates: &[(String, UpdateValue)],
) -> Result<QueryResult, LiteError> {
    upsert_coordinated(
        engine,
        None,
        collection,
        document_id,
        value_bytes,
        on_conflict_updates,
    )
    .await
}

pub(crate) async fn upsert_coordinated<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    permit: Option<&TextMutationPermit>,
    collection: &str,
    document_id: &str,
    value_bytes: &[u8],
    on_conflict_updates: &[(String, UpdateValue)],
) -> Result<QueryResult, LiteError> {
    unit::execute_coordinated(
        engine,
        permit,
        collection,
        vec![DocumentMutation::Upsert {
            id: document_id.to_owned().into(),
            body: value_bytes.to_vec(),
            on_conflict_updates: on_conflict_updates.to_vec(),
            valid_time: Default::default(),
        }],
        DocumentWriteOptions::local("UPSERT"),
    )
    .await
}

#[cfg(test)]
mod tests {
    use super::*;
    use nodedb_types::Value;
    use nodedb_types::columnar::{ColumnDef, ColumnType, StrictSchema};
    use std::collections::HashMap;

    #[tokio::test]
    async fn physical_strict_merge_preserves_omitted_defaults_and_insert_materializes_them() {
        let engine = crate::query::engine::test_engine().await;
        let schema = StrictSchema::new(vec![
            ColumnDef::required("key", ColumnType::Int64).with_primary_key(),
            ColumnDef::required("body", ColumnType::String),
            ColumnDef::nullable("n", ColumnType::Int64).with_default("9"),
        ])
        .expect("schema");
        engine
            .strict
            .create_collection("typed", schema)
            .await
            .expect("create");
        engine
            .strict
            .insert(
                crate::engine::fts::ordinal_admission::OrdinalAdmission::for_tests(),
                "typed",
                &[
                    Value::Integer(1),
                    Value::String("alpha".into()),
                    Value::Integer(2),
                ],
            )
            .await
            .expect("stored row");
        for key in [1, 2] {
            let payload = zerompk::to_msgpack_vec(&Value::Object(HashMap::from([
                ("key".into(), Value::Integer(key)),
                ("body".into(), Value::String("beta".into())),
            ])))
            .expect("payload");
            upsert(&engine, "typed", &key.to_string(), &payload, &[])
                .await
                .expect("physical upsert");
        }
        for (key, n) in [(1, 2), (2, 9)] {
            assert_eq!(
                engine
                    .strict
                    .get("typed", &Value::Integer(key))
                    .await
                    .expect("read"),
                Some(vec![
                    Value::Integer(key),
                    Value::String("beta".into()),
                    Value::Integer(n)
                ])
            );
        }
    }

    #[tokio::test]
    async fn physical_strict_upsert_binds_omitted_primary_keys_to_document_identity() {
        let engine = crate::query::engine::test_engine().await;
        for (collection, key_column) in [
            (
                "integers",
                ColumnDef::required("key", ColumnType::Int64).with_primary_key(),
            ),
            (
                "uuids",
                ColumnDef::required("key", ColumnType::Uuid)
                    .with_primary_key()
                    .with_default("UUID_V7"),
            ),
        ] {
            let schema = StrictSchema::new(vec![
                key_column,
                ColumnDef::required("body", ColumnType::String),
            ])
            .expect("schema");
            engine
                .strict
                .create_collection(collection, schema)
                .await
                .expect("create");
        }
        let payload = |body: &str| {
            zerompk::to_msgpack_vec(&Value::Object(HashMap::from([(
                "body".into(),
                Value::String(body.into()),
            )])))
            .expect("payload")
        };
        let uuid = "550e8400-e29b-41d4-a716-446655440000";
        for (collection, document_id, key) in [
            ("integers", "7", Value::Integer(7)),
            ("uuids", uuid, Value::Uuid(uuid.into())),
        ] {
            upsert(&engine, collection, document_id, &payload("alpha"), &[])
                .await
                .expect("insert omitted primary key");
            upsert(&engine, collection, document_id, &payload("beta"), &[])
                .await
                .expect("merge omitted primary key");
            assert_eq!(
                engine.strict.get(collection, &key).await.expect("read"),
                Some(vec![key.clone(), Value::String("beta".into())])
            );
            let updates = vec![
                (
                    "key".into(),
                    UpdateValue::Expr(nodedb_query::expr::SqlExpr::ExcludedColumn("key".into())),
                ),
                (
                    "body".into(),
                    UpdateValue::Expr(nodedb_query::expr::SqlExpr::ExcludedColumn("body".into())),
                ),
            ];
            upsert(
                &engine,
                collection,
                document_id,
                &payload("gamma"),
                &updates,
            )
            .await
            .expect("excluded omitted primary key");
            assert_eq!(
                engine.strict.get(collection, &key).await.expect("read"),
                Some(vec![key.clone(), Value::String("gamma".into())])
            );
            assert_eq!(
                engine
                    .strict
                    .list_rows(collection)
                    .await
                    .expect("rows")
                    .len(),
                1
            );
            let mismatched = match &key {
                Value::Integer(_) => Value::Integer(8),
                _ => Value::Uuid("550e8400-e29b-41d4-a716-446655440001".into()),
            };
            let bad_payload = zerompk::to_msgpack_vec(&Value::Object(HashMap::from([
                ("key".into(), mismatched.clone()),
                ("body".into(), Value::String("refused".into())),
            ])))
            .expect("mismatched payload");
            let error = upsert(&engine, collection, document_id, &bad_payload, &[])
                .await
                .expect_err("identity mismatch");
            assert!(
                matches!(error, LiteError::BadRequest { ref detail }
                if detail == "payload primary-key column 'key' differs from the strict target"),
                "{error:?}"
            );
            assert_eq!(
                engine
                    .strict
                    .get(collection, &key)
                    .await
                    .expect("unchanged row"),
                Some(vec![key, Value::String("gamma".into())])
            );
            assert!(
                engine
                    .strict
                    .get(collection, &mismatched)
                    .await
                    .expect("other identity")
                    .is_none()
            );
        }
    }
}
