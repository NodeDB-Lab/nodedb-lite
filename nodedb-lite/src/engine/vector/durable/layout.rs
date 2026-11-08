// SPDX-License-Identifier: Apache-2.0

//! Durable vector rows use one canonical index label and one document identity.

use crate::engine::vector::VectorIndexKey;
use crate::error::LiteError;

pub(crate) const ROW_PREFIX: &str = "vr:";
const LEN_DIGITS: usize = 8;

pub(crate) fn index_prefix(index_key: &VectorIndexKey) -> Result<Vec<u8>, LiteError> {
    let name = index_key.storage_name()?;
    let length = u32::try_from(name.len()).map_err(|_| LiteError::BadRequest {
        detail: "vector index label exceeds u32 bytes; choose shorter collection and field names"
            .into(),
    })?;
    Ok(format!("{ROW_PREFIX}{length:08x}{name}").into_bytes())
}

pub(crate) fn key(index_key: &VectorIndexKey, doc_id: &str) -> Result<Vec<u8>, LiteError> {
    let mut key = index_prefix(index_key)?;
    key.extend_from_slice(doc_id.as_bytes());
    Ok(key)
}

pub(crate) fn parse_key(row_key: &[u8]) -> Option<(VectorIndexKey, &str)> {
    let rest = row_key.strip_prefix(ROW_PREFIX.as_bytes())?;
    let length_bytes = rest.get(..LEN_DIGITS)?;
    if !length_bytes
        .iter()
        .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(byte))
    {
        return None;
    }
    let length = usize::from_str_radix(std::str::from_utf8(length_bytes).ok()?, 16).ok()?;
    let body = rest.get(LEN_DIGITS..)?;
    let name = std::str::from_utf8(body.get(..length)?).ok()?;
    let identity = VectorIndexKey::from_storage_name(name).ok()?;
    let doc_id = std::str::from_utf8(body.get(length..)?).ok()?;
    Some((identity, doc_id))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn component_pairs_and_document_ids_keep_exact_ownership() {
        let field = VectorIndexKey::new("a", "b");
        let collection = VectorIndexKey::new("a:b", "");
        let key = key(&field, "x:y\0z").unwrap();
        assert_eq!(parse_key(&key), Some((field.clone(), "x:y\0z")));
        assert!(!key.starts_with(&index_prefix(&collection).unwrap()));
        assert!(parse_key(b"vr:00000001ax").is_none());
        assert!(parse_key(b"v:a:b:x").is_none());
    }
}
