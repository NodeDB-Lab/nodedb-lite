// SPDX-License-Identifier: Apache-2.0

//! Graph heads name immutable backing generations and checked source revisions.

use crate::{
    engine::vector::{HnswIndex, VectorIndexKey, VectorState, durable::StoredVectorConfig},
    error::LiteError,
    nodedb::LockExt,
    storage::engine::{StorageEngine, WriteOp},
};
use nodedb_types::Namespace;

#[derive(Clone, Debug, PartialEq, Eq, zerompk::ToMessagePack, zerompk::FromMessagePack)]
pub struct GraphStamp {
    pub incarnation: String,
    pub revision: u64,
    pub generation: String,
}

#[derive(zerompk::ToMessagePack, zerompk::FromMessagePack)]
pub(crate) struct StoredGraphCheckpoint {
    pub stamp: GraphStamp,
    pub bytes: Vec<u8>,
    pub bindings: Vec<(String, u32)>,
    pub spans: Vec<crate::engine::vector::spans::PersistedSpan>,
}

pub(crate) struct PreparedGraphCheckpoint {
    pub ops: Vec<WriteOp>,
    #[cfg(not(target_arch = "wasm32"))]
    pub backing_name: Option<String>,
    pub config: StoredVectorConfig,
    pub stamp: GraphStamp,
    #[cfg(not(target_arch = "wasm32"))]
    pub sources: Vec<crate::engine::vector::segment::NodeSource>,
}

impl PreparedGraphCheckpoint {
    pub(crate) fn publish<S: StorageEngine>(self, state: &VectorState<S>, key: &VectorIndexKey) {
        self.config.publish(state, key);
        state
            .graph_revisions
            .lock_or_recover()
            .insert(key.clone(), self.stamp);
    }
}

#[cfg(not(target_arch = "wasm32"))]
pub(crate) fn backing_name(key: &VectorIndexKey, stamp: &GraphStamp) -> Result<String, LiteError> {
    let mut bytes =
        crate::storage::index_identity::encode(b"\xFFvg", key.collection(), key.field()).map_err(
            |error| LiteError::Storage {
                detail: error.to_string(),
            },
        )?;
    let suffix = zerompk::to_msgpack_vec(stamp).map_err(|error| LiteError::Serialization {
        detail: format!("encode vector backing stamp for {key}: {error}"),
    })?;
    bytes.extend(suffix);
    Ok(crate::storage::index_identity::object_name(&bytes))
}

/// Capture privately while the caller holds the resident index lock.
pub(crate) fn prepare_checkpoint<S: StorageEngine>(
    state: &VectorState<S>,
    key: &VectorIndexKey,
    index: &HnswIndex,
    segmented: bool,
) -> Result<PreparedGraphCheckpoint, LiteError> {
    let config = state.index_configs.lock_or_recover().get(key).cloned();
    let config = match config {
        Some(config) => config,
        None => StoredVectorConfig::new(
            index.dim(),
            index.params().clone(),
            state.per_index_config.lock_or_recover().get(key).cloned(),
        )?,
    };
    let stamp = state
        .graph_revisions
        .lock_or_recover()
        .get(key)
        .cloned()
        .unwrap_or_else(|| config.stamp());
    if stamp != config.stamp() || !config.matches_index(index) {
        return Err(LiteError::Corrupted {
            detail: format!(
                "vector graph {key} lags its committed source; reopen to rebuild checked source rows"
            ),
        });
    }
    prepare_checkpoint_with_config(state, key, index, config, segmented)
}

pub(crate) fn prepare_checkpoint_with_config<S: StorageEngine>(
    state: &VectorState<S>,
    key: &VectorIndexKey,
    index: &HnswIndex,
    config: StoredVectorConfig,
    segmented: bool,
) -> Result<PreparedGraphCheckpoint, LiteError> {
    let ids = state
        .vector_id_map
        .lock_or_recover()
        .index(key)
        .cloned()
        .unwrap_or_default();
    let spans = state
        .node_spans
        .lock_or_recover()
        .index(key)
        .cloned()
        .unwrap_or_default();
    prepare_checkpoint_with_metadata(key, index, config, segmented, &ids, &spans)
}

pub(crate) fn prepare_checkpoint_with_metadata(
    key: &VectorIndexKey,
    index: &HnswIndex,
    config: StoredVectorConfig,
    segmented: bool,
    ids: &crate::engine::vector::IndexIdMap,
    spans: &crate::engine::vector::IndexSpans,
) -> Result<PreparedGraphCheckpoint, LiteError> {
    if !config.matches_index(index) {
        return Err(LiteError::Corrupted {
            detail: format!(
                "vector graph {key} does not match its prepared config; rebuild with matching parameters"
            ),
        });
    }
    let stamp = config.stamp();
    let bytes = if segmented {
        index.graph_checkpoint_to_bytes()?
    } else {
        index.checkpoint_to_bytes()?
    };
    let bindings = ids
        .iter()
        .map(|(doc, node)| (doc.to_owned(), node))
        .collect();
    let spans = spans.to_entries();
    let envelope = StoredGraphCheckpoint {
        stamp: stamp.clone(),
        bytes,
        bindings,
        spans,
    };
    let bytes = zerompk::to_msgpack_vec(&envelope).map_err(|error| LiteError::Serialization {
        detail: format!("encode vector graph {key}: {error}"),
    })?;
    let ops = vec![
        config.put_op(key)?,
        WriteOp::Put {
            ns: Namespace::Vector,
            key: key.checkpoint_key()?,
            value: crate::storage::checksum::wrap(&bytes),
        },
    ];
    #[cfg(not(target_arch = "wasm32"))]
    let sources = if segmented {
        crate::engine::vector::segment::node_sources(index, Some(ids)).ok_or_else(|| {
            LiteError::Corrupted {
                detail: format!(
                    "vector index {key} has an unreadable unbound node; rebuild the index"
                ),
            }
        })?
    } else {
        Vec::new()
    };
    Ok(PreparedGraphCheckpoint {
        ops,
        #[cfg(not(target_arch = "wasm32"))]
        backing_name: if segmented {
            Some(backing_name(key, &stamp)?)
        } else {
            None
        },
        config,
        stamp,
        #[cfg(not(target_arch = "wasm32"))]
        sources,
    })
}

pub(crate) fn decode_checkpoint(
    raw: &[u8],
    envelope: &[u8],
) -> Result<StoredGraphCheckpoint, LiteError> {
    let bytes = crate::storage::checksum::unwrap(envelope).ok_or_else(|| {
        crate::engine::vector::durable::validate::invalid_saved(raw, "graph checksum mismatch")
    })?;
    let graph: StoredGraphCheckpoint =
        crate::engine::vector::durable::validate::decode_saved(raw, &bytes)?;
    if !crate::engine::vector::durable::valid_token(&graph.stamp.incarnation)
        || !crate::engine::vector::durable::valid_token(&graph.stamp.generation)
    {
        return Err(crate::engine::vector::durable::validate::invalid_saved(
            raw,
            "invalid graph incarnation or generation",
        ));
    }
    Ok(graph)
}
