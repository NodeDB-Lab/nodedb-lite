// SPDX-License-Identifier: Apache-2.0
use super::super::history_writes::HistoryWrite;
use super::super::is_strict;
use super::super::reads::{
    loro_value_to_ndb_value, msgpack_bytes_to_crdt_fields, ndb_value_to_loro,
};
use super::super::write_helpers::affected;
use super::super::write_helpers::{decode_strict_fields, fields_to_values, strict_schema};
use super::UpdateValue;
use crate::engine::crdt::engine::CrdtUnitWrite;
use crate::error::LiteError;
use crate::query::assignments::{coerce_to_columns, resolve_updates_with_excluded, row_object};
use crate::query::engine::LiteQueryEngine;
use crate::query::text_index::{reindex_documents_at, reindex_strict_rows};
use crate::storage::engine::StorageEngine;
use nodedb_types::result::QueryResult;
use nodedb_types::value::Value;
use std::collections::HashMap;

/// Upsert: insert or update. When `on_conflict_updates` is non-empty, applies
/// those assignments on conflict instead of merging the new value.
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
    permit: Option<&crate::engine::fts::coordinator::TextMutationPermit>,
    collection: &str,
    document_id: &str,
    value_bytes: &[u8],
    on_conflict_updates: &[(String, UpdateValue)],
) -> Result<QueryResult, LiteError> {
    if let Some(permit) = permit {
        return upsert_admitted(
            engine,
            permit,
            collection,
            document_id,
            value_bytes,
            on_conflict_updates,
        )
        .await;
    }
    let guard = engine.fts_state.admit_mutation().await;
    let result = upsert_admitted(
        engine,
        guard.permit(),
        collection,
        document_id,
        value_bytes,
        on_conflict_updates,
    )
    .await;
    guard.finish(result)
}

pub(crate) async fn upsert_admitted<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    permit: &crate::engine::fts::coordinator::TextMutationPermit,
    collection: &str,
    document_id: &str,
    value_bytes: &[u8],
    on_conflict_updates: &[(String, UpdateValue)],
) -> Result<QueryResult, LiteError> {
    let _permit = permit;
    if is_strict(engine, collection) {
        let schema = strict_schema(engine, collection)?;
        let pk_column = schema
            .columns
            .iter()
            .find(|column| column.primary_key)
            .ok_or_else(|| LiteError::BadRequest {
                detail: format!("strict collection '{collection}' has no primary key column"),
            })?;
        let mut incoming = coerce_to_columns(
            decode_strict_fields(value_bytes)?.into_iter().collect(),
            &schema.columns,
        )?;
        let pk = incoming.get(&pk_column.name).cloned().unwrap_or_else(|| {
            crate::query::engine_read::parse_pk_value(document_id, &pk_column.column_type)
        });
        if crate::query::value_utils::value_to_string(&pk) != document_id {
            return Err(LiteError::Unsupported {
                detail: format!(
                    "UPSERT payload primary key '{}' differs from identity '{document_id}'",
                    pk_column.name
                ),
            });
        }
        if matches!(pk, Value::Null) || !pk_column.column_type.accepts(&pk) {
            return Err(LiteError::BadRequest {
                detail: format!(
                    "primary key '{document_id}' does not match {}",
                    pk_column.column_type
                ),
            });
        }
        refuse_primary_key_change(&incoming, &pk_column.name, &pk)?;
        incoming
            .entry(pk_column.name.clone())
            .or_insert_with(|| pk.clone());
        let stored = engine.strict.get(collection, &pk).await?;
        if stored.is_none() || !on_conflict_updates.is_empty() {
            let defaults =
                crate::query::columnar_defaults::ColumnarDefaults::new(engine, &schema.columns)?;
            for column in &schema.columns {
                if !incoming.contains_key(&column.name)
                    && let Some(value) = defaults.value(&column.name)?
                {
                    incoming.insert(column.name.clone(), value);
                }
            }
        }
        match stored {
            Some(row) if !on_conflict_updates.is_empty() => {
                // Each assignment reads the stored row, with `EXCLUDED.col`
                // bound to the incoming row.
                let resolved = resolve_updates_with_excluded(
                    on_conflict_updates,
                    &row_object(&schema.columns, &row),
                    &Value::Object(incoming),
                    &engine.crs_context(),
                )?;
                let field_updates = coerce_to_columns(resolved, &schema.columns)?;
                refuse_primary_key_change(&field_updates, &pk_column.name, &pk)?;
                engine
                    .strict
                    .update(collection, &pk, &field_updates)
                    .await?;
            }
            Some(_) => {
                engine.strict.update(collection, &pk, &incoming).await?;
            }
            None => {
                let values = fields_to_values(&incoming.into_iter().collect::<Vec<_>>(), &schema);
                engine.strict.insert(collection, &values).await?;
            }
        }
        reindex_strict_rows(engine, collection, &[pk]).await?;
    } else {
        let mut history = HistoryWrite::begin(engine, permit, collection).await?;
        {
            let mut crdt = engine.crdt.lock().map_err(|_| LiteError::LockPoisoned)?;
            let stored = crdt.read(collection, document_id);
            match stored {
                Some(stored) if !on_conflict_updates.is_empty() => {
                    // Each assignment reads the stored row, with `EXCLUDED.col`
                    // bound to the incoming row. Unassigned fields keep their values.
                    let mut incoming: HashMap<String, Value> =
                        decode_strict_fields(value_bytes)?.into_iter().collect();
                    if let Some(id) = incoming.get("id")
                        && crate::query::value_utils::value_to_string(id) != document_id
                    {
                        return Err(LiteError::Unsupported {
                            detail: "UPSERT payload id differs from document identity".into(),
                        });
                    }
                    incoming
                        .entry("id".into())
                        .or_insert_with(|| Value::String(document_id.into()));
                    let mut current = loro_value_to_ndb_value(&stored);
                    if let Value::Object(fields) = &mut current {
                        fields
                            .entry("id".into())
                            .or_insert_with(|| Value::String(document_id.into()));
                    }
                    let resolved = resolve_updates_with_excluded(
                        on_conflict_updates,
                        &current,
                        &Value::Object(incoming),
                        &engine.crs_context(),
                    )?;
                    let pk = match &current {
                        Value::Object(fields) => fields.get("id").cloned(),
                        _ => None,
                    }
                    .unwrap_or_else(|| Value::String(document_id.into()));
                    refuse_primary_key_change(&resolved, "id", &pk)?;
                    let assigned: Vec<(String, loro::LoroValue)> = resolved
                        .into_iter()
                        .map(|(k, v)| (k, ndb_value_to_loro(v)))
                        .collect();
                    let fields: Vec<(&str, loro::LoroValue)> = assigned
                        .iter()
                        .map(|(k, v)| (k.as_str(), v.clone()))
                        .collect();
                    history.apply(
                        &mut crdt,
                        collection,
                        &[(document_id, CrdtUnitWrite::SetFields(&fields))],
                    )?;
                }
                stored => {
                    let incoming: HashMap<String, Value> =
                        decode_strict_fields(value_bytes)?.into_iter().collect();
                    if let Some(id) = incoming.get("id")
                        && crate::query::value_utils::value_to_string(id) != document_id
                    {
                        return Err(LiteError::Unsupported {
                            detail: "UPSERT payload id differs from document identity".into(),
                        });
                    }
                    let crdt_fields = msgpack_bytes_to_crdt_fields(value_bytes)?;
                    let loro_fields: Vec<(&str, loro::LoroValue)> = crdt_fields
                        .iter()
                        .map(|(k, v)| (k.as_str(), v.clone()))
                        .collect();
                    history.apply(
                        &mut crdt,
                        collection,
                        &[(
                            document_id,
                            if stored.is_some() {
                                CrdtUnitWrite::SetFields(&loro_fields)
                            } else {
                                CrdtUnitWrite::Upsert(&loro_fields)
                            },
                        )],
                    )?;
                }
            }
        }
        history.record(engine, collection, [document_id]).await?;
        reindex_documents_at(engine, collection, [document_id], history.ordinal())?;
    }
    Ok(affected(1, "UPSERT"))
}

fn refuse_primary_key_change(
    updates: &HashMap<String, Value>,
    field: &str,
    current: &Value,
) -> Result<(), LiteError> {
    if updates.get(field).is_some_and(|value| value != current) {
        return Err(LiteError::Unsupported {
            detail: format!("UPSERT cannot change primary key '{field}'"),
        });
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use nodedb_types::columnar::{ColumnDef, ColumnType, StrictSchema};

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
            assert!(matches!(error, LiteError::Unsupported { .. }));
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
