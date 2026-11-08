// SPDX-License-Identifier: Apache-2.0

//! Authoritative index parameters accompany durable vector rows.

use crate::{
    engine::vector::{HnswIndex, HnswParams, VectorIndexKey, VectorState},
    error::LiteError,
    nodedb::LockExt,
    storage::engine::{StorageEngine, WriteOp},
};
use nodedb_types::{Namespace, collection_config::VectorPrimaryConfig};
use std::sync::Arc;

#[derive(Clone, Debug, zerompk::ToMessagePack, zerompk::FromMessagePack)]
pub struct StoredVectorConfig {
    /// Zero means configured but awaiting its first vector dimension.
    pub dim: usize,
    pub params: HnswParams,
    pub primary: Option<VectorPrimaryConfig>,
    pub incarnation: String,
    pub revision: u64,
    pub graph_generation: String,
}

impl StoredVectorConfig {
    pub fn new(
        dim: usize,
        params: HnswParams,
        primary: Option<VectorPrimaryConfig>,
    ) -> Result<Self, LiteError> {
        let dim = if dim == 0 {
            primary.as_ref().map_or(0, |value| value.dim as usize)
        } else {
            dim
        };
        let config = Self {
            dim,
            params,
            primary,
            incarnation: nodedb_types::id_gen::uuid_v7(),
            revision: 0,
            graph_generation: nodedb_types::id_gen::uuid_v7(),
        };
        config.validate()?;
        Ok(config)
    }

    pub(crate) fn validate(&self) -> Result<(), LiteError> {
        if !valid_token(&self.incarnation) || !valid_token(&self.graph_generation) {
            return Err(LiteError::Corrupted { detail: "vector config contains an invalid incarnation or graph generation; restore a valid config".into() });
        }
        if self.params.m == 0 || self.params.m0 == 0 || self.params.ef_construction == 0 {
            return Err(LiteError::Corrupted { detail: "vector config requires positive m, m0 and ef_construction; restore a valid config".into() });
        }
        if let Some(primary) = &self.primary
            && primary.dim != 0
            && primary.dim as usize != self.dim
        {
            return Err(LiteError::Corrupted {
                detail: "vector config dimensions disagree; restore a valid config".into(),
            });
        }
        Ok(())
    }

    pub fn put_op(&self, key: &VectorIndexKey) -> Result<WriteOp, LiteError> {
        self.validate()?;
        let bytes = zerompk::to_msgpack_vec(self).map_err(|error| LiteError::Serialization {
            detail: format!("encode vector config for {key}: {error}"),
        })?;
        Ok(WriteOp::Put {
            ns: Namespace::Vector,
            key: key.config_key()?,
            value: crate::storage::checksum::wrap(&bytes),
        })
    }

    /// Publish only after the config and its source rows commit.
    pub fn publish<S: StorageEngine>(self, state: &VectorState<S>, key: &VectorIndexKey) {
        state.unloadable.lock_or_recover().remove(key);
        if let Some(primary) = &self.primary {
            state
                .per_index_config
                .lock_or_recover()
                .insert(key.clone(), primary.clone());
        } else {
            state.per_index_config.lock_or_recover().remove(key);
        }
        state
            .index_configs
            .lock_or_recover()
            .insert(key.clone(), self);
    }

    pub(crate) fn matches_index(&self, index: &HnswIndex) -> bool {
        let other = index.params();
        self.dim == index.dim()
            && self.params.m == other.m
            && self.params.m0 == other.m0
            && self.params.ef_construction == other.ef_construction
            && self.params.metric == other.metric
            && self.params.dtype == other.dtype
    }

    pub(crate) fn stamp(&self) -> crate::engine::vector::checkpoint::GraphStamp {
        crate::engine::vector::checkpoint::GraphStamp {
            incarnation: self.incarnation.clone(),
            revision: self.revision,
            generation: self.graph_generation.clone(),
        }
    }

    pub(crate) fn advance(&mut self) -> Result<(), LiteError> {
        self.revision = self
            .revision
            .checked_add(1)
            .ok_or_else(|| LiteError::Corrupted {
                detail: "vector source revision is exhausted; export and rebuild the index".into(),
            })?;
        self.graph_generation = nodedb_types::id_gen::uuid_v7();
        Ok(())
    }
}

pub(crate) fn valid_token(value: &str) -> bool {
    value.len() == 36
        && value.bytes().enumerate().all(|(position, byte)| {
            if matches!(position, 8 | 13 | 18 | 23) {
                byte == b'-'
            } else {
                byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte)
            }
        })
}

pub(crate) fn params_for_primary(primary: &VectorPrimaryConfig) -> HnswParams {
    HnswParams {
        m: usize::from(primary.m),
        m0: usize::from(primary.m) * 2,
        ef_construction: usize::from(primary.ef_construction),
        metric: primary.metric,
        dtype: primary.storage_dtype,
    }
}

pub(crate) async fn config_for_write<S: StorageEngine>(
    state: &Arc<VectorState<S>>,
    key: &VectorIndexKey,
    dim: usize,
) -> Result<StoredVectorConfig, LiteError> {
    capture_config(state, key, dim, None).await
}

pub(crate) async fn config_for_write_with_primary<S: StorageEngine>(
    state: &Arc<VectorState<S>>,
    key: &VectorIndexKey,
    dim: usize,
    primary: &VectorPrimaryConfig,
) -> Result<StoredVectorConfig, LiteError> {
    capture_config(state, key, dim, Some(primary)).await
}

async fn capture_config<S: StorageEngine>(
    state: &Arc<VectorState<S>>,
    key: &VectorIndexKey,
    dim: usize,
    primary_override: Option<&VectorPrimaryConfig>,
) -> Result<StoredVectorConfig, LiteError> {
    let saved = current_config(state, key).await?;
    let indices = crate::engine::vector::resident::lock_resident(state, key).await?;
    let mut primary = primary_override
        .cloned()
        .or_else(|| state.per_index_config.lock_or_recover().get(key).cloned())
        .or_else(|| saved.as_ref().and_then(|config| config.primary.clone()));
    let params = if let Some(index) = indices.get(key) {
        nodedb_vector::error::check_dim(index.dim(), dim)?;
        index.params().clone()
    } else if let Some(config) = &saved {
        if config.dim != 0 {
            nodedb_vector::error::check_dim(config.dim, dim)?;
        }
        config.params.clone()
    } else {
        primary.as_ref().map(params_for_primary).unwrap_or_default()
    };
    if let Some(primary) = &mut primary
        && primary.dim == 0
    {
        primary.dim = u32::try_from(dim).map_err(|_| LiteError::BadRequest {
            detail: format!("vector dimension {dim} exceeds u32; choose a smaller dimension"),
        })?;
    }
    let mut result = StoredVectorConfig::new(dim, params, primary)?;
    if let Some(saved) = saved {
        result.incarnation = saved.incarnation;
        result.revision = saved.revision;
    }
    result.advance()?;
    Ok(result)
}

async fn current_config<S: StorageEngine>(
    state: &VectorState<S>,
    key: &VectorIndexKey,
) -> Result<Option<StoredVectorConfig>, LiteError> {
    let saved = state.index_configs.lock_or_recover().get(key).cloned();
    let durable = load_config(state.storage.as_ref(), key).await?;
    Ok(match (saved, durable) {
        (Some(saved), Some(durable))
            if saved.incarnation != durable.incarnation || durable.revision > saved.revision =>
        {
            Some(durable)
        }
        (Some(saved), _) => Some(saved),
        (None, durable) => durable,
    })
}

pub(crate) fn mark_graph_current<S: StorageEngine>(state: &VectorState<S>, key: &VectorIndexKey) {
    if let Some(config) = state.index_configs.lock_or_recover().get(key) {
        state
            .graph_revisions
            .lock_or_recover()
            .insert(key.clone(), config.stamp());
    }
}

pub(crate) fn mark_graph_changed<S: StorageEngine>(state: &VectorState<S>, key: &VectorIndexKey) {
    state.codec_sidecars.lock_or_recover().remove(key);
    state.sidecar_revisions.lock_or_recover().remove(key);
    let mut configs = state.index_configs.lock_or_recover();
    if let Some(config) = configs.get_mut(key) {
        config.graph_generation = nodedb_types::id_gen::uuid_v7();
        state
            .graph_revisions
            .lock_or_recover()
            .insert(key.clone(), config.stamp());
    }
}

pub(crate) async fn load_config<S: StorageEngine>(
    storage: &S,
    key: &VectorIndexKey,
) -> Result<Option<StoredVectorConfig>, LiteError> {
    let raw = key.config_key()?;
    let Some(envelope) = storage.get(Namespace::Vector, &raw).await? else {
        return Ok(None);
    };
    let bytes = crate::storage::checksum::unwrap(&envelope)
        .ok_or_else(|| super::validate::invalid_saved(&raw, "config checksum mismatch"))?;
    let config: StoredVectorConfig = super::validate::decode_saved(&raw, &bytes)?;
    config
        .validate()
        .map_err(|error| super::validate::invalid_saved(&raw, error))?;
    Ok(Some(config))
}

/// Fence stale resident state before a read or checkpoint can publish it.
pub(crate) async fn check_source_authority<S: StorageEngine>(
    state: &VectorState<S>,
    key: &VectorIndexKey,
) -> Result<(), LiteError> {
    let memory = state.index_configs.lock_or_recover().get(key).cloned();
    let durable = load_config(state.storage.as_ref(), key).await?;
    if let Some(durable) = durable
        && !memory.as_ref().is_some_and(|memory| {
            memory.incarnation == durable.incarnation && memory.revision == durable.revision
        })
    {
        return Err(LiteError::Corrupted {
            detail: format!(
                "vector index {key} resident source revision disagrees with durable config; reopen to rebuild from checked source rows"
            ),
        });
    }
    Ok(())
}
