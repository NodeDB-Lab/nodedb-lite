// SPDX-License-Identifier: Apache-2.0
//! Apply a committed vector source write to the live graph in place.
use super::{PreparedVectorSource, VectorSourceMutation};
use crate::{
    engine::vector::{HnswIndex, VectorIndexKey, VectorState, checkpoint::GraphStamp},
    error::LiteError,
    nodedb::LockExt,
    storage::{
        engine::StorageEngine, publish_hook::CommitId, publish_notes::PublishNotes,
        source_commit::PreparedSourcePublication,
    },
};
use nodedb_vector::rerank::CodecName;
use std::collections::HashMap;

/// One change a committed write makes to the codec sidecar.
enum CodeChange {
    Insert(u32, Vec<f32>),
    Remove(u32),
}

impl<S: StorageEngine> PreparedSourcePublication for PreparedVectorSource<S> {
    /// A failed graph update logs after the gate, and the graph rebuilds at its next load.
    /// The lease, the replaced graph and the replaced sidecar drop after the gate.
    fn expose(self, _commit: CommitId) -> PublishNotes {
        let Self {
            state,
            key,
            config,
            mutations,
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
        if !indices.contains_key(&key) {
            // A graph evicted after preparation stays cold.
            // Its checkpoint trails the committed stamp, so its next load rebuilds from rows.
            if resident || dim == 0 {
                return notes;
            }
            indices.insert(key.clone(), HnswIndex::new(dim, params.clone()));
        }
        let Some(index) = indices.get_mut(&key) else {
            return notes;
        };
        let nodes_before = index.len();
        let codes = match apply(&state, index, &key, mutations, codec.is_some()) {
            Ok(codes) => codes,
            Err(error) => {
                // The committed rows stay the truth. A graph without the whole write never serves.
                discard(&state, &mut indices, &key, &mut notes);
                notes.after_gate(move || {
                    tracing::warn!(
                        index_key = %key,
                        %error,
                        "vector graph update failed after commit; the graph rebuilds from committed rows at its next load"
                    );
                });
                return notes;
            }
        };
        if reset {
            let empty = HnswIndex::new(index.dim(), params);
            notes.defer_drop(std::mem::replace(index, empty));
            state.vector_id_map.lock_or_recover().remove_index(&key);
            state.node_spans.lock_or_recover().forget_index(&key);
        }
        state
            .graph_revisions
            .lock_or_recover()
            .insert(key.clone(), stamp.clone());
        state.evicted.lock_or_recover().remove(&key);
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

/// Apply `mutations` to the live graph in order. Each upsert takes a new node.
///
/// Returns the sidecar changes, which hold vectors only when `keep_vectors` is set.
fn apply<S: StorageEngine>(
    state: &VectorState<S>,
    index: &mut HnswIndex,
    key: &VectorIndexKey,
    mutations: Vec<VectorSourceMutation>,
    keep_vectors: bool,
) -> Result<Vec<CodeChange>, LiteError> {
    let mut ids = state.vector_id_map.lock_or_recover();
    let mut all_spans = state.node_spans.lock_or_recover();
    let spans = all_spans.index_entry(key);
    let mut codes = Vec::new();
    for mutation in mutations {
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
    }
    Ok(codes)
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
    state.prepared_memory.lock_or_recover().remove(key);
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
