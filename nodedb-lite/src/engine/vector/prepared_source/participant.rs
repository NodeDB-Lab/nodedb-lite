// SPDX-License-Identifier: Apache-2.0
//! Encode a complete private vector source publication before storage I/O.
use super::{VectorPreparationLease, VectorSourceMutation};
use crate::{
    engine::vector::{
        HnswIndex, IndexIdMap, IndexSpans, VectorIndexKey, VectorState,
        checkpoint::{GraphStamp, prepare_checkpoint_with_metadata},
        durable::StoredVectorConfig,
    },
    error::LiteError,
    nodedb::LockExt,
    storage::{
        engine::{StorageEngine, WriteOp},
        source_commit::PreparedSourcePublication,
    },
};
use nodedb_types::{Namespace, collection_config::VectorPrimaryConfig};
use nodedb_vector::rerank::CodecSidecar;
use std::sync::Arc;

pub(crate) struct PreparedVectorSource<S: StorageEngine> {
    state: Arc<VectorState<S>>,
    key: VectorIndexKey,
    index: Option<HnswIndex>,
    ids: IndexIdMap,
    spans: IndexSpans,
    config: StoredVectorConfig,
    sidecar: Option<CodecSidecar>,
    writes: Vec<WriteOp>,
    stamp: GraphStamp,
    memory: super::memory::PreparedMemory,
    lease: VectorPreparationLease,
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
        let saved = state.index_configs.lock_or_recover().get(&key).cloned();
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
        let memory = super::memory::reserve(
            &state,
            &key,
            dim,
            &params,
            &mutations,
            primary.as_ref().is_some_and(|config| {
                config.quantization != nodedb_types::VectorQuantization::None
            }),
        )?;
        let mut candidate =
            crate::engine::vector::reconfigure::prepare_reconfigured_index_budgeted(
                &state,
                &key,
                dim,
                params.clone(),
                memory.size(),
            )
            .await?;
        let mut primary = primary;
        if let Some(primary) = &mut primary
            && primary.dim == 0
        {
            primary.dim = u32::try_from(dim).map_err(|_| LiteError::BadRequest {
                detail: format!("vector dimension {dim} exceeds u32; reduce dimensions"),
            })?;
        }
        let mut config = match candidate.source_config.take() {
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
        let mut sources =
            super::rows::read_sources(state.storage.as_ref(), &key, &mutations, dim).await?;
        let mut writes = Vec::with_capacity(mutations.len() + 3);
        for mutation in mutations {
            let document_id = mutation.document_id().to_owned();
            let ordinal = mutation.ordinal();
            let before = sources.remove(&document_id).flatten();
            let before_node = candidate.ids.node(&document_id);
            if before.is_some() != before_node.is_some() {
                return Err(LiteError::Corrupted {
                    detail: format!(
                        "vector source {key} document {document_id:?} disagrees with its binding; reopen and rebuild checked source rows"
                    ),
                });
            }
            let after = match mutation {
                VectorSourceMutation::Upsert { vector, .. } => Some(vector),
                VectorSourceMutation::Delete { .. } => None,
            };
            if let Some(vector) = &after {
                let index = candidate
                    .index
                    .as_mut()
                    .ok_or_else(|| LiteError::Corrupted {
                        detail: format!(
                            "vector source {key} has no prepared graph; rebuild the index"
                        ),
                    })?;
                let node = u32::try_from(index.len()).map_err(|_| LiteError::BadRequest {
                    detail: format!("vector index {key} exhausts node IDs; rebuild the index"),
                })?;
                index.insert(vector.clone())?;
                candidate.ids.bind(&document_id, node);
                candidate.spans.record_live(node, &document_id, ordinal);
                writes.push(crate::engine::vector::durable::put_op(
                    &key,
                    &document_id,
                    vector,
                )?);
            } else {
                candidate.ids.unbind_doc(&document_id);
                writes.push(crate::engine::vector::durable::remove_op(
                    &key,
                    &document_id,
                )?);
            }
            if let Some(node) = before_node {
                if let Some(index) = &mut candidate.index {
                    index.delete(node);
                }
                candidate.spans.end(node, &document_id, ordinal);
            }
            sources.insert(document_id, after);
        }
        let stamp = config.stamp();
        if let Some(index) = &candidate.index {
            let mut checkpoint = prepare_checkpoint_with_metadata(
                &key,
                index,
                config.clone(),
                false,
                &candidate.ids,
                &candidate.spans,
            )?;
            writes.append(&mut checkpoint.ops);
        } else {
            writes.push(config.put_op(&key)?);
        }
        let sidecar = match (
            config.primary.as_ref().and_then(|primary| {
                crate::engine::vector::sidecar::install::quant_to_codec_name(primary.quantization)
            }),
            candidate.index.as_ref(),
        ) {
            (Some(codec), Some(index)) if !candidate.ids.is_empty() => {
                Some(crate::engine::vector::sidecar::build::build_sidecar(
                    index,
                    &key,
                    codec,
                    &state.memory,
                )?)
            }
            _ => None,
        };
        writes.push(match &sidecar {
            Some(sidecar) => crate::engine::vector::sidecar::persist::prepare_sidecar_write(
                &key,
                stamp.clone(),
                sidecar,
            )?,
            None => WriteOp::Delete {
                ns: Namespace::Vector,
                key: key.sidecar_key()?,
            },
        });
        let graph_bytes = candidate
            .index
            .as_ref()
            .map_or(0, |index| index.memory_usage_bytes());
        let sidecar_bytes = writes
            .iter()
            .filter_map(|op| match op {
                WriteOp::Put {
                    key: raw, value, ..
                } if raw.starts_with(b"sidecar:") => Some(value.capacity()),
                _ => None,
            })
            .try_fold(0usize, |sum, bytes| sum.checked_add(bytes))
            .ok_or_else(|| LiteError::Backpressure {
                detail: format!(
                    "vector resident {key} exceeds addressable memory. Reduce the index"
                ),
            })?;
        let graph_bytes = graph_bytes
            .checked_mul(2)
            .ok_or_else(|| LiteError::Backpressure {
                detail: format!(
                    "vector resident {key} exceeds addressable memory. Reduce the index"
                ),
            })?;
        let metadata = candidate
            .ids
            .memory_usage_bytes()
            .checked_add(candidate.spans.memory_usage_bytes())
            .and_then(|bytes| bytes.checked_add(sidecar_bytes.checked_mul(2)?))
            .and_then(|bytes| {
                bytes.checked_add(sidecar.as_ref().map_or(0, |sidecar| sidecar.len() * 64))
            })
            .ok_or_else(|| LiteError::Backpressure {
                detail: format!(
                    "vector resident {key} exceeds addressable memory. Reduce the index"
                ),
            })?;
        let memory = memory.retain_actual(&state, &key, graph_bytes, metadata)?;
        Ok(Self {
            state,
            key,
            index: candidate.index,
            ids: candidate.ids,
            spans: candidate.spans,
            config,
            sidecar,
            writes,
            stamp,
            memory,
            lease,
        })
    }
    pub(crate) fn reset_empty(&mut self) -> Result<(), LiteError> {
        if !self.ids.is_empty() {
            return Err(LiteError::BadRequest {
                detail: format!(
                    "vector reset {} retains live bindings. Delete every source before resetting",
                    self.key
                ),
            });
        }
        let index = self
            .index
            .as_ref()
            .map(|index| HnswIndex::new(index.dim(), index.params().clone()));
        let spans = IndexSpans::default();
        let head = self.key.checkpoint_key()?;
        let sidecar = self.key.sidecar_key()?;
        let checkpoint = match &index {
            Some(index) => Some(prepare_checkpoint_with_metadata(
                &self.key,
                index,
                self.config.clone(),
                false,
                &self.ids,
                &spans,
            )?),
            None => None,
        };
        self.writes.retain(|op| match op {
            WriteOp::Put { key, .. } | WriteOp::Delete { key, .. } => {
                key != &head && key != &sidecar
            }
        });
        if let Some(mut checkpoint) = checkpoint {
            self.writes.append(&mut checkpoint.ops);
        }
        self.writes.push(WriteOp::Delete {
            ns: Namespace::Vector,
            key: sidecar,
        });
        self.memory.resident = self.state.memory.reserve(0).map_err(|error| {
            LiteError::Backpressure {
                detail: format!(
                    "vector reset {} cannot retain its reservation: {error}. Retry the statement",
                    self.key
                ),
            }
        })?;
        self.memory.metadata =
            self.state
                .memory
                .reserve(0)
                .map_err(|error| LiteError::Backpressure {
                    detail: format!(
                        "vector reset {} cannot retain metadata: {error}. Retry the statement",
                        self.key
                    ),
                })?;
        self.index = index;
        self.spans = spans;
        self.sidecar = None;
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
impl<S: StorageEngine> PreparedSourcePublication for PreparedVectorSource<S> {
    fn publish(self) {
        let Self {
            state,
            key,
            index,
            ids,
            spans,
            config,
            sidecar,
            memory,
            lease,
            stamp,
            ..
        } = self;
        let _lease = lease;
        let mut indices = state.hnsw_indices.lock_or_recover();
        if let Some(index) = index {
            indices.insert(key.clone(), index);
        } else {
            indices.remove(&key);
        }
        state
            .vector_id_map
            .lock_or_recover()
            .replace_index(&key, ids);
        state
            .node_spans
            .lock_or_recover()
            .replace_index(&key, spans);
        config.publish(&state, &key);
        state
            .graph_revisions
            .lock_or_recover()
            .insert(key.clone(), stamp.clone());
        if let Some(sidecar) = sidecar {
            state
                .codec_sidecars
                .lock_or_recover()
                .insert(key.clone(), sidecar);
            state
                .sidecar_revisions
                .lock_or_recover()
                .insert(key.clone(), stamp);
        } else {
            state.codec_sidecars.lock_or_recover().remove(&key);
            state.sidecar_revisions.lock_or_recover().remove(&key);
        }
        state.evicted.lock_or_recover().remove(&key);
        state.prepared_memory.lock_or_recover().insert(
            key,
            super::memory::RetainedVectorMemory {
                graph: Some(memory.resident),
                _metadata: memory.metadata,
            },
        );
        drop(memory.scratch);
    }
    fn abort(self, error: LiteError) -> LiteError {
        error
    }
    fn abandon(self) {}
}
