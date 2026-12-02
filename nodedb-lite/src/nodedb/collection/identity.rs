//! Provenance of persisted columnar identity declarations.

use nodedb_types::Namespace;
use nodedb_types::collection::CollectionType;
use nodedb_types::columnar::{ColumnarProfile, ColumnarSchema};
use nodedb_types::sync::wire::CollectionDescriptor;

use crate::error::LiteError;
use crate::storage::engine::StorageEngine;

use super::ddl::CollectionMeta;

pub(crate) const DECLARATION_RECORDED: &[u8] = b"1";

pub(crate) fn declaration_marker_key(collection: &str) -> Vec<u8> {
    format!("columnar_identity:{collection}").into_bytes()
}

pub(crate) async fn load_descriptor<S: StorageEngine>(
    storage: &S,
    collection: &str,
) -> Result<Option<CollectionDescriptor>, LiteError> {
    let key = format!("collection:{collection}");
    let Some(bytes) = storage.get(Namespace::Meta, key.as_bytes()).await? else {
        return Ok(None);
    };
    let meta: CollectionMeta =
        sonic_rs::from_slice(&bytes).map_err(|error| LiteError::Serialization {
            detail: format!("decode collection metadata for '{collection}': {error}"),
        })?;
    meta.descriptor_json
        .map(|json| sonic_rs::from_str(&json))
        .transpose()
        .map_err(|error| LiteError::Serialization {
            detail: format!("decode collection descriptor for '{collection}': {error}"),
        })
}

pub(crate) fn private_storage_index(
    descriptor: &CollectionDescriptor,
    schema: &ColumnarSchema,
) -> Option<usize> {
    if !matches!(
        descriptor.collection_type,
        CollectionType::Columnar(ColumnarProfile::Timeseries { .. })
    ) || !descriptor.declared_primary_key.is_empty()
    {
        return None;
    }
    schema.columns.iter().position(|column| {
        column.primary_key
            && !descriptor
                .fields
                .iter()
                .any(|(name, _)| name == &column.name)
    })
}
