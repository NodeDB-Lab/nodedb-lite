// SPDX-License-Identifier: Apache-2.0

//! The row identity of a native document collection: its declared key
//! column and the scalar identity a key value spells.

use std::collections::HashMap;

use nodedb_types::Value;

use crate::error::LiteError;

use super::materialize::protect_primary_key;

/// Refuse an assignment that changes the declared key column `field`.
pub(super) fn protect_assigned_key(
    collection: &str,
    field: &str,
    assigned: &HashMap<String, Value>,
    current: &Value,
) -> Result<(), LiteError> {
    let Some(proposed) = assigned.get(field) else {
        return Ok(());
    };
    let existing = current.get(field).ok_or_else(|| LiteError::Corrupted {
        detail: format!("native row in '{collection}' omits declared primary-key column '{field}'"),
    })?;
    if field == "id" {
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
        if let nodedb_types::collection::CollectionType::Document(
            nodedb_types::columnar::DocumentMode::Strict(schema),
        ) = descriptor.collection_type
        {
            return schema_primary_key(collection, &schema);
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
    Ok(None)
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
pub(super) fn declared_key_identity(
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
        Value::Decimal(value) => Ok(crate::query::coerce::sql_value_to_string(
            &nodedb_sql::types::SqlValue::Decimal(*value),
        )),
        Value::DateTime(value) => Ok(crate::query::coerce::sql_value_to_string(
            &nodedb_sql::types::SqlValue::Timestamptz(*value),
        )),
        Value::NaiveDateTime(value) => Ok(crate::query::coerce::sql_value_to_string(
            &nodedb_sql::types::SqlValue::Timestamp(*value),
        )),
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
