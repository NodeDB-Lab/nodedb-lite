// SPDX-License-Identifier: Apache-2.0
//! Apply a committed vector source write to the live graph in place.
use super::{PreparedVectorSource, VectorSourceMutation};
use crate::{
    engine::vector::{
        HnswIndex, IndexSpans, VectorIdMap, VectorIndexKey, VectorState, checkpoint::GraphStamp,
    },
    error::LiteError,
    nodedb::LockExt,
    storage::{
        engine::StorageEngine, publish_hook::CommitId, publish_notes::PublishNotes,
        source_commit::PreparedSourcePublication,
    },
};
use nodedb_vector::rerank::CodecName;
use std::collections::{HashMap, VecDeque};

/// Mutations applied per lock hold outside the reader gate.
const VECTOR_APPLY_CHUNK: usize = 64;

/// One change a committed write makes to the codec sidecar.
pub(super) enum CodeChange {
    Insert(u32, Vec<f32>),
    Remove(u32),
}

impl<S: StorageEngine> PreparedVectorSource<S> {
    fn apply_chunk(&mut self, limit: usize) -> Result<bool, LiteError> {
        if self.mutations.is_empty() || limit == 0 {
            return Ok(false);
        }
        let mut indices = self.state.hnsw_indices.lock_or_recover();
        if !indices.contains_key(&self.key) {
            if self.resident || self.config.dim == 0 {
                // Evicted after preparation; leave cold so expose lets next load rebuild.
                self.mutations.clear();
                return Ok(false);
            }
            indices.insert(
                self.key.clone(),
                HnswIndex::new(self.config.dim, self.config.params.clone()),
            );
        }
        let Some(index) = indices.get_mut(&self.key) else {
            return Ok(false);
        };
        if self.nodes_before.is_none() {
            self.nodes_before = Some(index.len());
        }
        let mut ids = self.state.vector_id_map.lock_or_recover();
        let mut all_spans = self.state.node_spans.lock_or_recover();
        let spans = all_spans.index_entry(&self.key);
        let keep_vectors = self.codec.is_some();
        let mut applied = 0;
        while applied < limit {
            let Some(mutation) = self.mutations.pop_front() else {
                break;
            };
            apply_one(
                index,
                &self.key,
                &mut ids,
                spans,
                mutation,
                keep_vectors,
                &mut self.codes,
            )?;
            applied += 1;
        }
        Ok(!self.mutations.is_empty())
    }
}

impl<S: StorageEngine> PreparedSourcePublication for PreparedVectorSource<S> {
    fn apply(&mut self, _commit: CommitId) {
        if self.reset || self.apply_error.is_some() {
            return;
        }
        while !self.mutations.is_empty() {
            match self.apply_chunk(VECTOR_APPLY_CHUNK) {
                Ok(true) => {}
                Ok(false) => break,
                Err(error) => {
                    self.apply_error = Some(error);
                    self.mutations.clear();
                    break;
                }
            }
        }
    }

    /// A failed graph update logs after the gate, and the graph rebuilds at its next load.
    /// The lease, the replaced graph and the replaced sidecar drop after the gate.
    fn expose(self, _commit: CommitId) -> PublishNotes {
        let Self {
            state,
            key,
            config,
            mutations,
            mut codes,
            nodes_before,
            apply_error,
            memory,
            lease,
            stamp,
            resident,
            codec,
            codec_changed,
            reset,
            ..
        } = self;
        let mut notes = PublishNotes::new();
        notes.defer_drop(lease);
        let dim = config.dim;
        let params = config.params.clone();
        let mut indices = state.hnsw_indices.lock_or_recover();
        let previous = state.graph_revisions.lock_or_recover().get(&key).cloned();
        config.publish(&state, &key);
        if let Some(error) = apply_error {
            fail_publish(&state, &mut indices, &key, codes, error, &mut notes);
            return notes;
        }
        if !indices.contains_key(&key) {
            // A graph evicted after preparation stays cold.
            // Its checkpoint trails the committed stamp, so its next load rebuilds from rows.
            if resident || dim == 0 {
                notes.defer_drop(codes);
                return notes;
            }
            indices.insert(key.clone(), HnswIndex::new(dim, params.clone()));
        }
        let Some(index) = indices.get_mut(&key) else {
            notes.defer_drop(codes);
            return notes;
        };
        let nodes_before = nodes_before.unwrap_or_else(|| index.len());
        if !mutations.is_empty()
            && let Err(error) =
                apply_remaining(&state, index, &key, mutations, codec.is_some(), &mut codes)
        {
            fail_publish(&state, &mut indices, &key, codes, error, &mut notes);
            return notes;
        }
        if reset {
            let empty = HnswIndex::new(index.dim(), params);
            notes.defer_drop(std::mem::replace(index, empty));
            state.vector_id_map.lock_or_recover().remove_index(&key);
            state.node_spans.lock_or_recover().forget_index(&key);
            if let Some(snapshots) = state.snapshots.get() {
                snapshots.bump_structural(key.collection());
            }
        }
        state
            .graph_revisions
            .lock_or_recover()
            .insert(key.clone(), stamp.clone());
        state.evicted.lock_or_recover().remove(&key);
        state.mark_key_mutated(&key);
        let sidecar = SidecarUpdate {
            codec,
            rebuild: codec_changed || reset,
            previous,
            stamp: &stamp,
            codes,
        };
        sidecar.publish(&state, index, &key, &mut notes);
        drop(indices);
        memory.retain(&state, &key, nodes_before, reset);
        notes
    }

    fn abort(self, error: LiteError) -> LiteError {
        error
    }

    fn abandon(self) {}
}

fn fail_publish<S: StorageEngine>(
    state: &VectorState<S>,
    indices: &mut HashMap<VectorIndexKey, HnswIndex>,
    key: &VectorIndexKey,
    codes: Vec<CodeChange>,
    error: LiteError,
    notes: &mut PublishNotes,
) {
    // The committed rows stay the truth. A graph without the whole write never serves.
    discard(state, indices, key, notes);
    notes.defer_drop(codes);
    let key = key.clone();
    notes.after_gate(move || {
        tracing::warn!(
            index_key = %key,
            %error,
            "vector graph update failed after commit; the graph rebuilds from committed rows at its next load"
        );
    });
}

fn apply_remaining<S: StorageEngine>(
    state: &VectorState<S>,
    index: &mut HnswIndex,
    key: &VectorIndexKey,
    mutations: VecDeque<VectorSourceMutation>,
    keep_vectors: bool,
    codes: &mut Vec<CodeChange>,
) -> Result<(), LiteError> {
    let mut ids = state.vector_id_map.lock_or_recover();
    let mut all_spans = state.node_spans.lock_or_recover();
    let spans = all_spans.index_entry(key);
    for mutation in mutations {
        apply_one(index, key, &mut ids, spans, mutation, keep_vectors, codes)?;
    }
    Ok(())
}

/// Apply one mutation to the live graph. Each upsert takes a new node.
fn apply_one(
    index: &mut HnswIndex,
    key: &VectorIndexKey,
    ids: &mut VectorIdMap,
    spans: &mut IndexSpans,
    mutation: VectorSourceMutation,
    keep_vectors: bool,
    codes: &mut Vec<CodeChange>,
) -> Result<(), LiteError> {
    let (document_id, after, ordinal) = match mutation {
        VectorSourceMutation::Upsert {
            document_id,
            vector,
            ordinal,
        } => (document_id, Some(vector), ordinal),
        VectorSourceMutation::Delete {
            document_id,
            ordinal,
        } => (document_id, None, ordinal),
    };
    let before = ids.node(key, &document_id);
    match after {
        Some(vector) => {
            let node = u32::try_from(index.len()).map_err(|_| LiteError::BadRequest {
                detail: format!("vector index {key} exhausts node IDs; rebuild the index"),
            })?;
            let code = keep_vectors.then(|| vector.clone());
            index.insert(vector)?;
            ids.bind(key, &document_id, node);
            spans.record_live(node, &document_id, ordinal);
            if let Some(vector) = code {
                codes.push(CodeChange::Insert(node, vector));
            }
        }
        None => {
            ids.unbind_doc(key, &document_id);
        }
    }
    if let Some(old) = before {
        index.delete(old);
        spans.end(old, &document_id, ordinal);
        codes.push(CodeChange::Remove(old));
    }
    Ok(())
}

/// Drop every derived structure of `key`, so its next load rebuilds it from the committed rows.
///
/// The removed graph and sidecar drop after the gate.
fn discard<S: StorageEngine>(
    state: &VectorState<S>,
    indices: &mut HashMap<VectorIndexKey, HnswIndex>,
    key: &VectorIndexKey,
    notes: &mut PublishNotes,
) {
    notes.defer_drop(indices.remove(key));
    state.vector_id_map.lock_or_recover().remove_index(key);
    state.node_spans.lock_or_recover().forget_index(key);
    notes.defer_drop(state.codec_sidecars.lock_or_recover().remove(key));
    state.sidecar_revisions.lock_or_recover().remove(key);
    state.graph_revisions.lock_or_recover().remove(key);
    state.flushed_stamps.lock_or_recover().remove(key);
    state.prepared_memory.lock_or_recover().remove(key);
    state.mark_key_mutated(key);
}

/// The sidecar side of one committed write.
struct SidecarUpdate<'a> {
    codec: Option<CodecName>,
    /// Train a new sidecar even when the live one is current.
    rebuild: bool,
    /// The graph stamp before this write.
    previous: Option<GraphStamp>,
    stamp: &'a GraphStamp,
    codes: Vec<CodeChange>,
}

impl SidecarUpdate<'_> {
    /// Encode the changes into a current sidecar, or train a new one from the live graph.
    ///
    /// A training error leaves no sidecar. Search trains one on demand and reranks in FP32 until then.
    /// Encode and training errors log after the gate. A replaced sidecar drops after the gate.
    fn publish<S: StorageEngine>(
        self,
        state: &VectorState<S>,
        index: &HnswIndex,
        key: &VectorIndexKey,
        notes: &mut PublishNotes,
    ) {
        let Some(codec) = self.codec else {
            notes.defer_drop(state.codec_sidecars.lock_or_recover().remove(key));
            state.sidecar_revisions.lock_or_recover().remove(key);
            return;
        };
        let current = !self.rebuild
            && self.previous.is_some()
            && state.sidecar_revisions.lock_or_recover().get(key) == self.previous.as_ref();
        {
            let mut sidecars = state.codec_sidecars.lock_or_recover();
            if current && let Some(sidecar) = sidecars.get_mut(key) {
                for code in &self.codes {
                    match code {
                        CodeChange::Insert(node, vector) => {
                            if let Err(error) = sidecar.encode_and_insert(*node, vector) {
                                let (index_key, id) = (key.clone(), *node);
                                notes.after_gate(move || {
                                    tracing::warn!(
                                        index_key = %index_key,
                                        id,
                                        %error,
                                        "sidecar encode_and_insert failed; row falls back to FP32 rerank"
                                    );
                                });
                            }
                        }
                        CodeChange::Remove(node) => sidecar.remove(*node),
                    }
                }
                drop(sidecars);
                self.mark_current(state, key);
                return;
            }
            notes.defer_drop(sidecars.remove(key));
        }
        state.sidecar_revisions.lock_or_recover().remove(key);
        let bound = state
            .vector_id_map
            .lock_or_recover()
            .index(key)
            .is_some_and(|ids| !ids.is_empty());
        if !bound {
            return;
        }
        match crate::engine::vector::sidecar::build::build_sidecar(index, key, codec, &state.memory)
        {
            Ok(sidecar) => {
                state
                    .codec_sidecars
                    .lock_or_recover()
                    .insert(key.clone(), sidecar);
                self.mark_current(state, key);
            }
            Err(error) => {
                let index_key = key.clone();
                notes.after_gate(move || {
                    tracing::warn!(
                        index_key = %index_key,
                        %error,
                        "sidecar training failed after commit; search trains it on demand"
                    );
                });
            }
        }
    }

    fn mark_current<S: StorageEngine>(&self, state: &VectorState<S>, key: &VectorIndexKey) {
        state
            .sidecar_revisions
            .lock_or_recover()
            .insert(key.clone(), self.stamp.clone());
    }
}
