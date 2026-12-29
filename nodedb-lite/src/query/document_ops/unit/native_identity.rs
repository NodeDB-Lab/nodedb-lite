// SPDX-License-Identifier: Apache-2.0

//! The row identity of a native document collection: its declared key
//! column and the scalar identity a key value spells.

use std::collections::HashMap;

use nodedb_types::Value;

use crate::error::LiteError;

#[cfg(feature = "sql")]
use super::materialize::protect_primary_key;

/// Refuse an assignment that changes the key column `field`.
#[cfg(feature = "sql")]
pub(super) fn protect_assigned_key(
    collection: &str,
    field: &str,
    declared: bool,
    assigned: &HashMap<String, Value>,
    current: &Value,
) -> Result<(), LiteError> {
    let Some(proposed) = assigned.get(field) else {
        return Ok(());
    };
    let existing = current.get(field).ok_or_else(|| LiteError::Corrupted {
        detail: format!("native row in '{collection}' omits declared primary-key column '{field}'"),
    })?;
    if !declared && field == "id" {
        return protect_primary_key(collection, field, proposed, existing);
    }
    if declared_key_identity(collection, field, proposed)?
        != declared_key_identity(collection, field, existing)?
    {
        return Err(LiteError::BadRequest {
            detail: format!("primary-key column '{field}' in '{collection}' cannot change"),
        });
    }
    Ok(())
}

/// Read persisted metadata for `collection` and return its declared key column.
pub(crate) async fn declared_primary_key_of<S: crate::storage::engine::StorageEngine>(
    storage: &S,
    collection: &str,
) -> Result<Option<String>, LiteError> {
    #[cfg(feature = "sql")]
    let metadata = super::super::field_rules::read_meta(storage, collection).await?;
    #[cfg(not(feature = "sql"))]
    let metadata = storage
        .get(
            nodedb_types::Namespace::Meta,
            format!("collection:{collection}").as_bytes(),
        )
        .await?
        .as_deref()
        .map(|bytes| {
            sonic_rs::from_slice::<crate::nodedb::CollectionMeta>(bytes).map_err(|error| {
                LiteError::Corrupted {
                    detail: format!("collection metadata for '{collection}' is invalid: {error}"),
                }
            })
        })
        .transpose()?;
    declared_primary_key(collection, metadata.as_ref())
}

/// The key column `metadata` declares. `None` when it declares none.
pub(super) fn declared_primary_key(
    collection: &str,
    metadata: Option<&crate::nodedb::CollectionMeta>,
) -> Result<Option<String>, LiteError> {
    let Some(metadata) = metadata else {
        return Ok(None);
    };
    if let Some(json) = metadata.descriptor_json.as_deref() {
        let descriptor: nodedb_types::sync::wire::CollectionDescriptor =
            sonic_rs::from_str(json).map_err(|error| LiteError::Corrupted {
                detail: format!("collection descriptor for '{collection}' is invalid: {error}"),
            })?;
        // A native document write keys a row by one column.
        match descriptor.declared_primary_key.as_slice() {
            [] => {}
            [key] => return Ok(Some(key.clone())),
            keys => {
                return Err(LiteError::Unsupported {
                    detail: format!(
                        "native collection '{collection}' declares a composite PRIMARY KEY ({}); \
                         a native document write keys a row by one column",
                        keys.join(", ")
                    ),
                });
            }
        }
        match descriptor.collection_type {
            nodedb_types::collection::CollectionType::Document(
                nodedb_types::columnar::DocumentMode::Strict(schema),
            ) => return schema_primary_key(collection, &schema),
            nodedb_types::collection::CollectionType::Document(
                nodedb_types::columnar::DocumentMode::Schemaless,
            ) => return schemaless_fields_primary_key(collection, &descriptor.fields),
            _ => {}
        }
    }
    if metadata.collection_type == "document_strict"
        && let Some(json) = metadata.config_json.as_deref()
    {
        let schema: nodedb_types::columnar::StrictSchema =
            sonic_rs::from_str(json).map_err(|error| LiteError::Corrupted {
                detail: format!("native strict schema for '{collection}' is invalid: {error}"),
            })?;
        return schema_primary_key(collection, &schema);
    }
    if matches!(
        metadata.collection_type.as_str(),
        "document" | "document_schemaless"
    ) {
        return schemaless_fields_primary_key(collection, &metadata.fields);
    }
    Ok(None)
}

fn schemaless_fields_primary_key(
    collection: &str,
    fields: &[(String, String)],
) -> Result<Option<String>, LiteError> {
    let keys: Vec<&str> = fields
        .iter()
        .filter(|(_, type_hint)| {
            #[cfg(feature = "sql")]
            {
                crate::query::catalog_columns::declares_key(type_hint)
            }
            #[cfg(not(feature = "sql"))]
            {
                let upper = type_hint.to_ascii_uppercase();
                let words: Vec<&str> = upper.split_whitespace().collect();
                words.windows(2).any(|w| w == ["PRIMARY", "KEY"])
            }
        })
        .map(|(name, _)| name.as_str())
        .collect();
    match keys.as_slice() {
        [] => Ok(None),
        [key] => Ok(Some((*key).to_owned())),
        keys => Err(LiteError::Unsupported {
            detail: format!(
                "native collection '{collection}' declares a composite PRIMARY KEY ({}); \
                 a native document write keys a row by one column",
                keys.join(", ")
            ),
        }),
    }
}

fn schema_primary_key(
    collection: &str,
    schema: &nodedb_types::columnar::StrictSchema,
) -> Result<Option<String>, LiteError> {
    let keys: Vec<_> = schema
        .columns
        .iter()
        .filter(|column| column.primary_key)
        .collect();
    match keys.as_slice() {
        [] => Ok(None),
        [column] => Ok(Some(column.name.clone())),
        _ => Err(LiteError::BadRequest {
            detail: format!(
                "native collection '{collection}' requires an explicit declared document primary-key field"
            ),
        }),
    }
}

/// The document identity key value `value` of column `field` spells.
pub(crate) fn declared_key_identity(
    collection: &str,
    field: &str,
    value: &Value,
) -> Result<String, LiteError> {
    match value {
        Value::String(_)
        | Value::Integer(_)
        | Value::Float(_)
        | Value::Bool(_)
        | Value::Uuid(_) => Ok(crate::query::value_utils::value_to_string(value)),
        Value::Decimal(value) => {
            #[cfg(feature = "sql")]
            {
                Ok(crate::query::coerce::sql_value_to_string(
                    &nodedb_sql::types::SqlValue::Decimal(*value),
                ))
            }
            #[cfg(not(feature = "sql"))]
            {
                Ok(value.to_string())
            }
        }
        Value::DateTime(value) => {
            #[cfg(feature = "sql")]
            {
                Ok(crate::query::coerce::sql_value_to_string(
                    &nodedb_sql::types::SqlValue::Timestamptz(*value),
                ))
            }
            #[cfg(not(feature = "sql"))]
            {
                Ok(crate::query::value_utils::value_to_string(
                    &Value::DateTime(*value),
                ))
            }
        }
        Value::NaiveDateTime(value) => {
            #[cfg(feature = "sql")]
            {
                Ok(crate::query::coerce::sql_value_to_string(
                    &nodedb_sql::types::SqlValue::Timestamp(*value),
                ))
            }
            #[cfg(not(feature = "sql"))]
            {
                Ok(crate::query::value_utils::value_to_string(
                    &Value::NaiveDateTime(*value),
                ))
            }
        }
        Value::Null => Err(LiteError::BadRequest {
            detail: format!(
                "declared primary-key column '{field}' in '{collection}' cannot be NULL"
            ),
        }),
        _ => Err(LiteError::BadRequest {
            detail: format!(
                "declared primary-key column '{field}' in '{collection}' has no native scalar document identity; supply a scalar key"
            ),
        }),
    }
}

/// Resolve `(doc_id, pk_to_insert)` for a programmatic `Document` write
/// against any primary key `declared_pk` on `collection`.
///
/// When a key is declared, empty `doc_id` falls back to `fields[pk]`, a
/// mismatch between `doc_id` and `fields[pk]` is refused, and missing or `Null`
/// keys on both sides are refused.
pub(crate) fn resolve_document_identity(
    collection: &str,
    declared_pk: Option<&str>,
    doc_id: &str,
    fields: &HashMap<String, Value>,
) -> Result<(String, Option<String>), LiteError> {
    let Some(pk) = declared_pk else {
        let id = if doc_id.is_empty() {
            nodedb_types::id_gen::uuid_v7()
        } else {
            doc_id.to_owned()
        };
        return Ok((id, None));
    };
    let field_id = fields
        .get(pk)
        .map(|val| declared_key_identity(collection, pk, val))
        .transpose()?;
    let resolved = match (doc_id.is_empty(), field_id) {
        (true, None) => {
            return Err(LiteError::BadRequest {
                detail: format!(
                    "document for '{collection}' omits declared primary-key column '{pk}'"
                ),
            });
        }
        (true, Some(from_field)) if from_field.is_empty() => {
            return Err(LiteError::BadRequest {
                detail: format!(
                    "declared primary-key column '{pk}' in '{collection}' cannot be empty"
                ),
            });
        }
        (true, Some(from_field)) => from_field,
        (false, Some(from_field)) if from_field != doc_id => {
            return Err(LiteError::BadRequest {
                detail: format!(
                    "document id '{doc_id}' differs from declared primary-key column '{pk}' ('{from_field}') in '{collection}'"
                ),
            });
        }
        (false, _) => doc_id.to_owned(),
    };
    let insert_pk = (!fields.contains_key(pk)).then(|| pk.to_owned());
    Ok((resolved, insert_pk))
}

/// Resolve an owned `Document` identity and backfill `fields[pk]` when absent.
pub(crate) async fn resolve_owned_document_identity<S: crate::storage::engine::StorageEngine>(
    storage: &S,
    collection: &str,
    mut doc: nodedb_types::document::Document,
) -> Result<(String, HashMap<String, Value>), LiteError> {
    let declared_pk = declared_primary_key_of(storage, collection).await?;
    let (doc_id, insert_pk) =
        resolve_document_identity(collection, declared_pk.as_deref(), &doc.id, &doc.fields)?;
    if let Some(pk) = insert_pk {
        doc.fields.insert(pk, Value::String(doc_id.clone()));
    }
    Ok((doc_id, doc.fields))
}
