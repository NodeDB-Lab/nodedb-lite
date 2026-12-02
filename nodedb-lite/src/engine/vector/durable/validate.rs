// SPDX-License-Identifier: Apache-2.0

//! Read-only identity and primary-row checks before startup publishes state.

use super::config::{StoredVectorConfig, load_config};
use crate::{engine::vector::VectorIndexKey, error::LiteError, storage::engine::StorageEngine};
use nodedb_types::Namespace;
use std::collections::HashMap;
use zerompk::{FromMessagePack, Read, SliceReader};

pub(crate) fn invalid_saved(key: &[u8], detail: impl std::fmt::Display) -> LiteError {
    LiteError::Corrupted {
        detail: format!(
            "invalid vector record {key:02X?}: {detail}. Open with the matching earlier build to export and rebuild, or restore a valid backup"
        ),
    }
}

pub(crate) fn decode_saved<T: for<'de> FromMessagePack<'de>>(
    key: &[u8],
    bytes: &[u8],
) -> Result<T, LiteError> {
    let mut reader = SliceReader::new(bytes);
    let value = T::read(&mut reader).map_err(|error| invalid_saved(key, error))?;
    if !matches!(reader.peek_marker(), Err(zerompk::Error::BufferTooSmall)) {
        return Err(invalid_saved(key, "trailing payload bytes"));
    }
    Ok(value)
}

pub(crate) async fn read_configs<S: StorageEngine>(
    storage: &S,
) -> Result<HashMap<VectorIndexKey, StoredVectorConfig>, LiteError> {
    let mut configs = HashMap::new();
    let mut graph_keys = Vec::new();
    let mut start: Option<Vec<u8>> = None;
    loop {
        let keys = storage
            .scan_keys_range(Namespace::Vector, start.as_deref(), None, 128)
            .await?;
        if keys.is_empty() {
            break;
        }
        for raw in &keys {
            if let Some(label) = raw.strip_prefix(b"vc:") {
                let key = parse_label(raw, label)?;
                let config = load_config(storage, &key)
                    .await?
                    .ok_or_else(|| invalid_saved(raw, "config disappeared during restore"))?;
                configs.insert(key, config);
            } else if let Some(label) = raw.strip_prefix(b"hnsw:") {
                let key = parse_label(raw, label)?;
                graph_keys.push((raw.clone(), key));
            } else if let Some(label) = raw.strip_prefix(b"sidecar:") {
                parse_label(raw, label)?;
                let bytes = storage
                    .get(Namespace::Vector, raw)
                    .await?
                    .ok_or_else(|| invalid_saved(raw, "sidecar disappeared during restore"))?;
                crate::engine::vector::sidecar::persist::validate_envelope(raw, &bytes)?;
            } else if raw.starts_with(b"v:") {
                return Err(invalid_saved(raw, "obsolete ambiguous vector row identity"));
            } else if raw.starts_with(super::layout::ROW_PREFIX.as_bytes()) {
                let (key, _) = super::layout::parse_key(raw)
                    .ok_or_else(|| invalid_saved(raw, "invalid durable vector identity"))?;
                // Ordered namespace scans visit every vc: config before any vr: row.
                let config = configs.get(&key).ok_or_else(|| {
                    invalid_saved(raw, "durable vector has no authoritative config")
                })?;
                let value = storage.get(Namespace::Vector, raw).await?.ok_or_else(|| {
                    invalid_saved(raw, "durable vector disappeared during restore")
                })?;
                if config.dim == 0 || value.len() % 4 != 0 || value.len() / 4 != config.dim {
                    return Err(invalid_saved(
                        raw,
                        "vector byte length disagrees with its config dimension",
                    ));
                }
            }
        }
        if let Some(mut last) = keys.into_iter().last() {
            last.push(0);
            start = Some(last);
        }
    }
    for (raw, key) in graph_keys {
        if configs.get(&key).is_none_or(|config| config.dim == 0) {
            let bytes = storage
                .get(Namespace::Vector, &raw)
                .await?
                .ok_or_else(|| invalid_saved(&raw, "graph disappeared during restore"))?;
            crate::engine::vector::checkpoint::decode_checkpoint(&raw, &bytes)?;
        }
    }
    Ok(configs)
}

fn parse_label(raw: &[u8], label: &[u8]) -> Result<VectorIndexKey, LiteError> {
    let label = std::str::from_utf8(label).map_err(|error| invalid_saved(raw, error))?;
    VectorIndexKey::from_storage_name(label).map_err(|error| invalid_saved(raw, error))
}
