//! Columnar identity policy from persisted collection declarations.

use nodedb_types::columnar::{ColumnType, ColumnarSchema};
use nodedb_types::{DEFAULT_IDENTITY_COLUMN, Namespace, Value};

use crate::error::LiteError;
use crate::nodedb::collection::identity::{
    DECLARATION_RECORDED, declaration_marker_key, load_descriptor, private_storage_index,
};
use crate::storage::engine::StorageEngine;

pub(super) struct IdentityPolicy {
    pub(super) declared: bool,
    implicit_index: Option<usize>,
}

impl IdentityPolicy {
    pub(super) async fn load<S: StorageEngine>(
        storage: &S,
        collection: &str,
        schema: &ColumnarSchema,
    ) -> Result<Self, LiteError> {
        let descriptor = load_descriptor(storage, collection).await?;
        let private_index = descriptor
            .as_ref()
            .and_then(|descriptor| private_storage_index(descriptor, schema));
        let declared = match descriptor {
            Some(descriptor) if !descriptor.declared_primary_key.is_empty() => true,
            Some(_) => {
                let marker = storage
                    .get(Namespace::Meta, &declaration_marker_key(collection))
                    .await?;
                if marker.as_deref() != Some(DECLARATION_RECORDED) {
                    return Err(LiteError::Unsupported {
                        detail: format!(
                            "columnar collection '{collection}' has ambiguous identity metadata; recreate the collection before inserting"
                        ),
                    });
                }
                false
            }
            None => schema.columns.iter().any(|column| column.primary_key),
        };
        let implicit_index = private_index.or_else(|| {
            (!declared)
                .then(|| {
                    schema.columns.iter().position(|column| {
                        column.primary_key
                            && column.name == DEFAULT_IDENTITY_COLUMN
                            && column.column_type == ColumnType::String
                    })
                })
                .flatten()
        });
        Ok(Self {
            declared,
            implicit_index,
        })
    }

    pub(super) fn materialize(&self, row: &mut [Value]) {
        if let Some(index) = self.implicit_index
            && let Some(value @ Value::Null) = row.get_mut(index)
        {
            *value = Value::String(nodedb_types::id_gen::uuid_v7());
        }
    }
}
