// SPDX-License-Identifier: Apache-2.0
//! Declared vector-primary row shape.

use super::common::EMBEDDING_DIM_FIELD;
use crate::error::LiteError;
use crate::query::engine::LiteQueryEngine;
use crate::storage::engine::StorageEngine;
use nodedb_types::collection_config::VectorPrimaryConfig;
use nodedb_types::sync::wire::CollectionDescriptor;
use nodedb_types::{Namespace, Value};

pub(crate) struct RowMetadata {
    pub primary: Option<VectorPrimaryConfig>,
    pub primary_key: String,
    pub columns: Vec<String>,
}

impl RowMetadata {
    pub async fn read<S: StorageEngine>(
        engine: &LiteQueryEngine<S>,
        collection: &str,
        field: &str,
    ) -> Result<Self, LiteError> {
        let mut result = Self {
            primary: None,
            primary_key: "id".into(),
            columns: Vec::new(),
        };
        let Some(bytes) = engine
            .storage
            .get(
                Namespace::Meta,
                format!("collection:{collection}").as_bytes(),
            )
            .await?
        else {
            return Ok(result);
        };
        let meta: crate::nodedb::CollectionMeta =
            sonic_rs::from_slice(&bytes).map_err(|error| LiteError::Corrupted {
                detail: format!("collection metadata for '{collection}' is invalid: {error}"),
            })?;
        result.columns = meta.fields.into_iter().map(|(name, _)| name).collect();
        if let Some(json) = meta.descriptor_json {
            let descriptor: CollectionDescriptor =
                sonic_rs::from_str(&json).map_err(|error| LiteError::Corrupted {
                    detail: format!("collection descriptor for '{collection}' is invalid: {error}"),
                })?;
            if descriptor.name != collection {
                return Err(LiteError::Corrupted {
                    detail: format!(
                        "collection descriptor name '{}' differs from '{collection}'",
                        descriptor.name
                    ),
                });
            }
            if !matches!(
                descriptor.primary,
                nodedb_types::collection_config::PrimaryEngine::Vector
            ) && descriptor.vector_primary.is_some()
            {
                return Err(LiteError::Corrupted {
                    detail: format!(
                        "non-vector descriptor for '{collection}' contains vector-primary config"
                    ),
                });
            }
            // A vector-primary collection keys a row by one column. Any other
            // collection reads no vector row shape from its key.
            let declared_primary_key = match descriptor.declared_primary_key.as_slice() {
                [] => None,
                [single] => Some(single.clone()),
                _ if descriptor.vector_primary.is_none() => None,
                _ => {
                    return Err(LiteError::Corrupted {
                        detail: format!(
                            "vector-primary collection '{collection}' has multiple primary-key fields"
                        ),
                    });
                }
            };
            result.primary_key = declared_primary_key.clone().unwrap_or_else(|| "id".into());
            result.primary = descriptor.vector_primary;
            if let nodedb_types::collection::CollectionType::Document(
                nodedb_types::columnar::DocumentMode::Strict(schema),
            ) = descriptor.collection_type
            {
                if declared_primary_key.is_none() {
                    let keys: Vec<_> = schema
                        .columns
                        .iter()
                        .filter(|column| column.primary_key)
                        .collect();
                    match keys.as_slice() {
                        [] => {}
                        [column] => result.primary_key = column.name.clone(),
                        _ => {
                            return Err(LiteError::Corrupted {
                                detail: format!(
                                    "vector-primary collection '{collection}' has multiple primary-key fields"
                                ),
                            });
                        }
                    }
                }
                result.columns = schema
                    .columns
                    .into_iter()
                    .map(|column| column.name)
                    .collect();
            } else if !descriptor.fields.is_empty() {
                result.columns = descriptor
                    .fields
                    .into_iter()
                    .map(|(name, _)| name)
                    .collect();
            }
            if matches!(
                descriptor.primary,
                nodedb_types::collection_config::PrimaryEngine::Vector
            ) && result.primary.is_none()
            {
                return Err(LiteError::Corrupted {
                    detail: format!(
                        "vector-primary descriptor for '{collection}' omits vector config"
                    ),
                });
            }
        }
        if let Some(primary) = &result.primary {
            if primary.vector_field.is_empty() {
                return Err(LiteError::Corrupted {
                    detail: format!(
                        "vector-primary descriptor for '{collection}' has an empty vector field"
                    ),
                });
            }
            if !result.columns.contains(&primary.vector_field) {
                result.columns.push(primary.vector_field.clone());
            }

            if !field.is_empty() && primary.vector_field != field {
                return Err(LiteError::BadRequest {
                    detail: format!(
                        "vector-primary field '{field}' differs from declared field '{}' in '{collection}'",
                        primary.vector_field
                    ),
                });
            }
        }
        Ok(result)
    }

    pub fn public_row(
        &self,
        id: &str,
        row: &loro::LoroValue,
        field: &str,
        vector: &[f32],
    ) -> Result<Value, LiteError> {
        let Value::Object(mut fields) = crate::nodedb::convert::loro_value_to_value(row)? else {
            return Err(LiteError::Corrupted {
                detail: format!("vector-primary payload '{id}' is not an object"),
            });
        };
        if !self.columns.iter().any(|name| name == EMBEDDING_DIM_FIELD) {
            fields.remove(EMBEDDING_DIM_FIELD);
        }
        fields
            .entry(self.primary_key.clone())
            .or_insert_with(|| Value::String(id.into()));
        fields.insert(field.into(), Value::Vector(vector.to_vec().into()));
        Ok(Value::Object(fields))
    }
}
