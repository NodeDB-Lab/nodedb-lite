// SPDX-License-Identifier: Apache-2.0

//! Exact vector index ownership and canonical storage labels.

use crate::error::LiteError;

const ROOT: &[u8] = b"\xFFvec";

/// One collection's base vector or one named vector field.
#[derive(
    Clone,
    Debug,
    PartialEq,
    Eq,
    Hash,
    PartialOrd,
    Ord,
    serde::Serialize,
    serde::Deserialize,
    zerompk::ToMessagePack,
    zerompk::FromMessagePack,
)]
pub struct VectorIndexKey {
    collection: String,
    field: String,
}

impl VectorIndexKey {
    pub fn new(collection: &str, field: &str) -> Self {
        Self {
            collection: collection.to_owned(),
            field: field.to_owned(),
        }
    }

    pub fn collection(&self) -> &str {
        &self.collection
    }

    pub fn field(&self) -> &str {
        &self.field
    }

    pub(crate) fn storage_name(&self) -> Result<String, LiteError> {
        let bytes = crate::storage::index_identity::encode(ROOT, &self.collection, &self.field)
            .map_err(|error| LiteError::Storage {
                detail: error.to_string(),
            })?;
        Ok(crate::storage::index_identity::object_name(&bytes))
    }

    pub(crate) fn from_storage_name(name: &str) -> Result<Self, LiteError> {
        let bytes = crate::storage::index_identity::object_bytes(name)
            .ok_or_else(|| invalid_identity(name.as_bytes()))?;
        let (collection, field) = crate::storage::index_identity::decode(ROOT, &bytes)
            .ok_or_else(|| invalid_identity(name.as_bytes()))?;
        Ok(Self::new(collection, field))
    }

    pub(crate) fn checkpoint_key(&self) -> Result<Vec<u8>, LiteError> {
        Ok(format!("hnsw:{}", self.storage_name()?).into_bytes())
    }

    pub(crate) fn sidecar_key(&self) -> Result<Vec<u8>, LiteError> {
        Ok(format!("sidecar:{}", self.storage_name()?).into_bytes())
    }

    pub(crate) fn config_key(&self) -> Result<Vec<u8>, LiteError> {
        Ok(format!("vc:{}", self.storage_name()?).into_bytes())
    }

    /// The row naming this index's vector segments that no graph head references.
    #[cfg(not(target_arch = "wasm32"))]
    pub(crate) fn segment_ledger_key(&self) -> Result<Vec<u8>, LiteError> {
        Ok(format!("vseg:{}", self.storage_name()?).into_bytes())
    }
}

impl std::fmt::Display for VectorIndexKey {
    fn fmt(&self, out: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            out,
            "collection {:?}, field {:?}",
            self.collection, self.field
        )
    }
}

pub(crate) fn invalid_identity(key: &[u8]) -> LiteError {
    LiteError::Corrupted {
        detail: format!(
            "invalid vector index identity {key:02X?}. Open with the matching earlier build to export and rebuild, or restore a valid backup"
        ),
    }
}
