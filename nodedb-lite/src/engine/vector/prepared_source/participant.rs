// SPDX-License-Identifier: Apache-2.0
//! Encode the durable effects of one vector source write before storage I/O.
//!
//! The batch holds the source rows and the advanced config only. The live
//! graph is derived state. It takes the mutations in place after commit, and
//! a flush checkpoints it. A crash before that flush leaves a checkpoint whose
//! stamp trails the committed config, so the next load rebuilds from the rows.
use super::memory::PreparedMemory;
use super::{VectorPreparationLease, VectorSourceMutation};
use crate::{
    engine::vector::{
        VectorIndexKey, VectorState, checkpoint::GraphStamp, durable::StoredVectorConfig,
    },
    error::LiteError,
    nodedb::LockExt,
    storage::engine::{StorageEngine, WriteOp},
};
use nodedb_types::collection_config::VectorPrimaryConfig;
use nodedb_vector::rerank::CodecName;
use std::collections::{HashMap, VecDeque};
use std::sync::Arc;

pub(crate) struct PreparedVectorSource<S: StorageEngine> {
    pub(super) state: Arc<VectorState<S>>,
    pub(super) key: VectorIndexKey,
    pub(super) config: StoredVectorConfig,
    pub(super) mutations: VecDeque<VectorSourceMutation>,
    pub(super) codes: Vec<super::publish::CodeChange>,
    pub(super) nodes_before: Option<usize>,
    pub(super) apply_error: Option<LiteError>,
    pub(super) writes: Vec<WriteOp>,
    pub(super) stamp: GraphStamp,
    pub(super) memory: PreparedMemory,
    pub(super) lease: VectorPreparationLease,
    /// The live graph was resident once preparation loaded it.
    pub(super) resident: bool,
    /// The rerank codec the committed config names.
    pub(super) codec: Option<CodecName>,
    /// The committed config names another quantization than the live sidecar.
    pub(super) codec_changed: bool,
    /// Live bindings after every mutation applies.
    pub(super) remaining: usize,
    /// The graph restarts empty at publication.
    pub(super) reset: bool,
}

impl<S: StorageEngine> PreparedVectorSource<S> {
    pub(crate) async fn prepare(
        state: Arc<VectorState<S>>,
        lease: VectorPreparationLease,
        key: VectorIndexKey,
        mutations: Vec<VectorSourceMutation>,
        primary: Option<VectorPrimaryConfig>,
    ) -> Result<Self, LiteError> {
        lease.check(&state)?;
        crate::engine::vector::durable::check_source_authority(&state, &key).await?;
        // Load a cold or evicted graph, so the mutations apply to it in place after commit.
        let (resident, saved, nodes) = {
            let indices = crate::engine::vector::resident::lock_resident(&state, &key).await?;
            let saved = state.index_configs.lock_or_recover().get(&key).cloned();
            let nodes = indices.get(&key).map_or(0, |index| index.len());
            let resident = match indices.get(&key) {
                Some(index) => {
                    let actual = state.graph_revisions.lock_or_recover().get(&key).cloned();
                    if saved.as_ref().is_none_or(|config| {
                        actual.as_ref() != Some(&config.stamp()) || !config.matches_index(index)
                    }) {
                        return Err(LiteError::Corrupted {
                            detail: format!(
                                "vector graph {key} trails its source config; reopen to rebuild checked source rows"
                            ),
                        });
                    }
                    true
                }
                None => false,
            };
            (resident, saved, nodes)
        };
        let primary = primary.or_else(|| saved.as_ref().and_then(|config| config.primary.clone()));
        let params = saved
            .as_ref()
            .map(|config| config.params.clone())
            .or_else(|| {
                primary
                    .as_ref()
                    .map(crate::engine::vector::durable::params_for_primary)
            })
            .unwrap_or_default();
        let dim = saved
            .as_ref()
            .map(|config| config.dim)
            .filter(|dim| *dim != 0)
            .or_else(|| {
                primary
                    .as_ref()
                    .map(|config| config.dim as usize)
                    .filter(|dim| *dim != 0)
            })
            .or_else(|| {
                mutations.iter().find_map(|mutation| match mutation {
                    VectorSourceMutation::Upsert { vector, .. } => Some(vector.len()),
                    VectorSourceMutation::Delete { .. } => None,
                })
            })
            .unwrap_or(0);
        for mutation in &mutations {
            if let VectorSourceMutation::Upsert { vector, .. } = mutation {
                if vector.is_empty() {
                    return Err(LiteError::BadRequest {
                        detail:
                            "vector source requires a nonempty vector; provide at least one element"
                                .into(),
                    });
                }
                nodedb_vector::error::check_dim(dim, vector.len())?;
            }
        }
        let codec = primary.as_ref().and_then(|config| {
            crate::engine::vector::sidecar::install::quant_to_codec_name(config.quantization)
        });
        if let Some(codec) = codec {
            crate::engine::vector::sidecar::build::check_codec(codec, dim)?;
        }
        let codec_changed = saved
            .as_ref()
            .and_then(|config| config.primary.as_ref())
            .map(|config| config.quantization)
            != primary.as_ref().map(|config| config.quantization);
        let train = codec.is_some() && (codec_changed || !sidecar_current(&state, &key));
        let memory = super::memory::reserve(&state, &key, dim, &params, &mutations, nodes, train)?;
        let mut primary = primary;
        if let Some(primary) = &mut primary
            && primary.dim == 0
        {
            primary.dim = u32::try_from(dim).map_err(|_| LiteError::BadRequest {
                detail: format!("vector dimension {dim} exceeds u32; reduce dimensions"),
            })?;
        }
        let mut config = match saved {
            Some(mut config) => {
                config.dim = dim;
                config.params = params;
                config.primary = primary;
                config
            }
            None => StoredVectorConfig::new(dim, params, primary)?,
        };
        config.advance()?;
        config.validate()?;
        let sources =
            super::rows::read_sources(state.storage.as_ref(), &key, &mutations, dim).await?;
        let remaining = remaining_bindings(&state, &key, &mutations, &sources)?;
        let mut writes = Vec::with_capacity(mutations.len() + 1);
        for mutation in &mutations {
            writes.push(match mutation {
                VectorSourceMutation::Upsert {
                    document_id,
                    vector,
                    ..
                } => crate::engine::vector::durable::put_op(&key, document_id, vector)?,
                VectorSourceMutation::Delete { document_id, .. } => {
                    crate::engine::vector::durable::remove_op(&key, document_id)?
                }
            });
        }
        writes.push(config.put_op(&key)?);
        let stamp = config.stamp();
        Ok(Self {
            state,
            key,
            config,
            mutations: mutations.into(),
            codes: Vec::new(),
            nodes_before: None,
            apply_error: None,
            writes,
            stamp,
            memory,
            lease,
            resident,
            codec,
            codec_changed,
            remaining,
            reset: false,
        })
    }

    /// Restart the graph empty at publication, which clears its tombstones.
    pub(crate) fn reset_empty(&mut self) -> Result<(), LiteError> {
        if self.remaining != 0 {
            return Err(LiteError::BadRequest {
                detail: format!(
                    "vector reset {} retains live bindings. Delete every source before resetting",
                    self.key
                ),
            });
        }
        self.reset = true;
        Ok(())
    }

    pub(crate) fn take_writes(&mut self) -> Vec<WriteOp> {
        std::mem::take(&mut self.writes)
    }

    #[cfg(test)]
    pub(crate) fn stamp(&self) -> &GraphStamp {
        &self.stamp
    }

    pub(crate) fn retain_lease(&self) -> VectorPreparationLease {
        self.lease.clone()
    }
}

/// The live sidecar of `key` encodes the live graph's generation.
fn sidecar_current<S: StorageEngine>(state: &VectorState<S>, key: &VectorIndexKey) -> bool {
    let Some(graph) = state.graph_revisions.lock_or_recover().get(key).cloned() else {
        return false;
    };
    state.codec_sidecars.lock_or_recover().contains_key(key)
        && state.sidecar_revisions.lock_or_recover().get(key) == Some(&graph)
}

/// Count the live bindings of `key` after `mutations`, checking each source row against its binding.
fn remaining_bindings<S: StorageEngine>(
    state: &VectorState<S>,
    key: &VectorIndexKey,
    mutations: &[VectorSourceMutation],
    sources: &HashMap<String, Option<Vec<f32>>>,
) -> Result<usize, LiteError> {
    let ids = state.vector_id_map.lock_or_recover();
    let live = ids.index(key);
    let mut remaining = live.map_or(0, |ids| ids.len());
    let mut bound: HashMap<&str, bool> = HashMap::new();
    for mutation in mutations {
        let document_id = mutation.document_id();
        let before = match bound.get(document_id) {
            Some(before) => *before,
            None => {
                let row = sources.get(document_id).is_some_and(Option::is_some);
                let node = live.and_then(|ids| ids.node(document_id)).is_some();
                if row != node {
                    return Err(LiteError::Corrupted {
                        detail: format!(
                            "vector source {key} document {document_id:?} disagrees with its binding; reopen and rebuild checked source rows"
                        ),
                    });
                }
                node
            }
        };
        let after = matches!(mutation, VectorSourceMutation::Upsert { .. });
        if before && !after {
            remaining = remaining.saturating_sub(1);
        } else if !before && after {
            remaining = remaining.saturating_add(1);
        }
        bound.insert(document_id, after);
    }
    Ok(remaining)
}
