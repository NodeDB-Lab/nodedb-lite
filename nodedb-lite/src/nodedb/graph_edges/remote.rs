// SPDX-License-Identifier: Apache-2.0

//! Remote edge adjacency maintenance under the shared graph write gate.
//!
//! A remote write to an `__edges__` collection refreshes the CSR from the
//! committed rows: an Origin delta or row push, a peer delta applied through
//! SQL, and the rollback or rename of a rejected local delta. The refresh
//! runs as the last step of the write's source publication, so the CSR
//! changes only after the rows are durable and live.

use std::collections::BTreeSet;
use std::sync::{Arc, Mutex};

use nodedb_graph::GraphError;
use nodedb_mem::ScopedMemory;
#[cfg(not(target_arch = "wasm32"))]
use nodedb_types::error::NodeDbResult;

use crate::engine::crdt::CrdtEngine;
use crate::engine::fts::FtsState;
use crate::engine::graph::checkpoint::is_edge_collection;
use crate::engine::graph::edge::EDGE_CRDT_PREFIX;
use crate::engine::graph::index::CsrIndex;
use crate::engine::graph::published::{CsrMap, CsrPublished, cow_csr_mut_replaced, with_csr_write};
use crate::engine::graph::tracker::{CsrTrackerHandle, tracked_put_edge, tracked_remove_edge};
use crate::error::LiteError;
use crate::nodedb::{LockExt, NodeDbLite};
use crate::query::document_ops::source_commit::SourceCommitFinalizer;
use crate::storage::engine::StorageEngine;
use crate::storage::publish_hook::CommitId;
use crate::storage::publish_notes::PublishNotes;

use super::gate::EdgeWriteGuard;
#[cfg(feature = "sql")]
use super::handles::EdgeUnitHandles;

/// The CSR refresh of one remote write to an `__edges__` collection.
pub(crate) struct RemoteEdgeRefresh {
    crdt: Arc<Mutex<CrdtEngine>>,
    csr: CsrMap,
    csr_published: Arc<Mutex<Arc<CsrPublished>>>,
    csr_state: CsrTrackerHandle,
    memory: ScopedMemory,
    /// The `__edges__` CRDT collection.
    collection: String,
    scope: RefreshScope,
}

/// The rows a refresh reads.
enum RefreshScope {
    /// The rows a write changed, and the `(src, label, dst, edge_id)` tuples
    /// they held before it.
    Rows {
        rows: Vec<String>,
        prior: Vec<(String, String, String, String)>,
    },
    /// Every row of the collection.
    Whole,
}

/// Decoded edge fields from a CRDT edge row and its canonical `EdgeId` key.
struct RemoteEdge {
    src: String,
    label: String,
    dst: String,
    edge_id: String,
    weight: f64,
}

impl RemoteEdge {
    fn key_triple(&self) -> (String, String, String) {
        (self.src.clone(), self.label.clone(), self.dst.clone())
    }

    fn into_prior(self) -> (String, String, String, String) {
        (self.src, self.label, self.dst, self.edge_id)
    }
}

/// Why a refresh leaves the CSR short of the committed rows.
enum RefreshError {
    /// A row disagrees with its edge key. The CSR skips that row.
    Refused(LiteError),
    /// The CSR refused an edge or a node label of a committed row.
    Diverged(LiteError),
}

/// The CSR refusal `error`, in its class, with `detail` as its text.
fn adjacency_error(error: GraphError, detail: String) -> RefreshError {
    RefreshError::Diverged(match LiteError::from(error) {
        LiteError::ProgramLimitExceeded { .. } => LiteError::ProgramLimitExceeded { detail },
        LiteError::Backpressure { .. } => LiteError::Backpressure { detail },
        _ => LiteError::Storage { detail },
    })
}

impl RemoteEdgeRefresh {
    /// Run the refresh. A refused row returns its error. A CSR refusal
    /// leaves the CSR behind the live rows, so it also fences source commits
    /// until the database reopens. A fenced database never flushes, so its
    /// stored CSR checkpoints stay untrusted and the reopen rebuilds them.
    #[cfg(not(target_arch = "wasm32"))]
    fn run_fencing(&self, fts: &Arc<FtsState>) -> Result<(), LiteError> {
        let mut notes = PublishNotes::new();
        let outcome = self.run_noting(fts, &mut notes);
        notes.handle();
        outcome
    }

    /// [`Self::run_fencing`] with the log and the fence in `notes`, for a
    /// refresh under the storage reader gate.
    fn run_noting(&self, fts: &Arc<FtsState>, notes: &mut PublishNotes) -> Result<(), LiteError> {
        match self.run(notes) {
            Ok(()) => Ok(()),
            Err(RefreshError::Refused(error)) => Err(error),
            Err(RefreshError::Diverged(error)) => {
                let detail = format!(
                    "the graph index refused a committed remote edge: {error}. Reopen the database before writing"
                );
                let fts = Arc::clone(fts);
                notes.after_gate(move || {
                    tracing::error!(%detail, "fenced source commits after a graph index refusal");
                    fts.commits.fence(detail);
                });
                Err(error)
            }
        }
    }

    /// Bring the CSR of the graph collection in line with the live rows.
    fn run(&self, notes: &mut PublishNotes) -> Result<(), RefreshError> {
        let Some(graph) = self.collection.strip_prefix(EDGE_CRDT_PREFIX) else {
            return Ok(());
        };
        match &self.scope {
            RefreshScope::Rows { rows, prior } => self.run_rows(graph, rows, prior, notes),
            RefreshScope::Whole => self.run_whole(graph, notes),
        }
    }

    fn run_rows(
        &self,
        graph: &str,
        rows: &[String],
        prior: &[(String, String, String, String)],
        notes: &mut PublishNotes,
    ) -> Result<(), RefreshError> {
        let collection = self.collection.as_str();
        let crdt = self.crdt.lock_or_recover();
        let mut current = Vec::new();
        let mut refused = None;
        for id in rows {
            let Some(edge) = crdt
                .read(collection, id)
                .and_then(|row| remote_edge_tuple(id, row))
            else {
                continue;
            };
            match check_remote_edge_key(collection, id, &edge.key_triple()) {
                Ok(()) => current.push(edge),
                Err(error) => {
                    refused.get_or_insert(error);
                }
            }
        }
        drop(crdt);
        let touched = [graph];
        with_csr_write(
            &self.csr,
            &self.csr_published,
            notes,
            Some(&touched),
            |indices, deferred| -> Result<(), RefreshError> {
                let mut tracker = self.csr_state.lock_or_recover();
                let mut mem = match indices.get(graph) {
                    Some(idx) if tracker.has_collection(graph) => {
                        let _ = idx;
                        tracker.collection_mem_bytes(graph)
                    }
                    Some(idx) => idx.estimated_memory_bytes(),
                    None => 8,
                };
                let slot = indices
                    .entry(graph.to_string())
                    .or_insert_with(|| Arc::new(CsrIndex::new(self.memory.clone())));
                let (index, replaced) =
                    cow_csr_mut_replaced(slot, &self.memory).map_err(RefreshError::Diverged)?;
                if let Some(old) = replaced {
                    deferred.push(old);
                }
                for (src, label, dst, edge_id) in prior {
                    tracked_remove_edge(index, &mut mem, src, label, dst, edge_id);
                }
                let mut put_err: Option<RefreshError> = None;
                for edge in current {
                    if let Err(error) = tracked_put_edge(
                        index,
                        &mut mem,
                        &edge.src,
                        &edge.label,
                        &edge.dst,
                        &edge.edge_id,
                        edge.weight,
                    ) {
                        let detail = format!(
                            "remote edge adjacency rejected '{collection}' ({})-[{}]->({}): {error}; correct the remote edge and retry",
                            edge.src, edge.label, edge.dst
                        );
                        put_err = Some(adjacency_error(error, detail));
                        break;
                    }
                }
                tracker.record_mutation(graph, mem);
                if let Some(err) = put_err {
                    return Err(err);
                }
                Ok(())
            },
        )?;
        refused.map_or(Ok(()), |error| Err(RefreshError::Refused(error)))
    }

    /// Replace the CSR of `graph` with one built from every live row. The
    /// node labels of the replaced CSR carry over.
    fn run_whole(&self, graph: &str, notes: &mut PublishNotes) -> Result<(), RefreshError> {
        let collection = self.collection.as_str();
        let mut index = CsrIndex::new(self.memory.clone());
        let crdt = self.crdt.lock_or_recover();
        let mut refused = None;
        for id in crdt.list_ids(collection) {
            let Some(row) = crdt.read(collection, &id) else {
                continue;
            };
            let Some(edge) = remote_edge_tuple(&id, row) else {
                continue;
            };
            if let Err(error) = check_remote_edge_key(collection, &id, &edge.key_triple()) {
                refused.get_or_insert(error);
                continue;
            }
            index
                .put_edge_with_id_in_collection(
                    &edge.src,
                    &edge.label,
                    &edge.dst,
                    &edge.edge_id,
                    "",
                    edge.weight,
                )
                .map(drop)
                .map_err(|error| {
                    let detail = format!(
                        "remote edge adjacency rejected '{collection}'/'{id}': {error}; correct the remote edge and retry"
                    );
                    adjacency_error(error, detail)
                })?;
        }
        drop(crdt);
        let touched = [graph];
        with_csr_write(
            &self.csr,
            &self.csr_published,
            notes,
            Some(&touched),
            |indices, deferred| -> Result<(), RefreshError> {
                if let Some(replaced) = indices.get(graph) {
                    for (node, labels) in replaced.labeled_nodes() {
                        for label in labels {
                            index.add_node_label(node, label).map_err(|error| {
                                let detail = format!("remote edge adjacency of '{collection}' refused label '{label}' of node '{node}': {error}; inspect the graph memory limits");
                                adjacency_error(error, detail)
                            })?;
                        }
                    }
                }
                let inserted = Arc::new(index);
                self.csr_state
                    .lock_or_recover()
                    .record_recomputed(graph, &inserted);
                if let Some(old) = indices.insert(graph.to_string(), inserted) {
                    deferred.push(old);
                }
                Ok(())
            },
        )?;
        refused.map_or(Ok(()), |error| Err(RefreshError::Refused(error)))
    }
}

/// The error a remote edge refresh left for its write, if any.
pub(crate) struct RemoteEdgeOutcome(Arc<Mutex<Option<LiteError>>>);

impl RemoteEdgeOutcome {
    /// The write's result once its source commit returns.
    pub(crate) fn into_result(self) -> Result<(), LiteError> {
        match self.0.lock_or_recover().take() {
            Some(error) => Err(error),
            None => Ok(()),
        }
    }
}

/// The publication step of a remote edge write. It holds the edge gate of
/// the graph collection until the batch resolves, and refreshes the CSR
/// once the batch commits.
struct RemoteEdgePublication {
    refresh: Option<RemoteEdgeRefresh>,
    fts: Arc<FtsState>,
    _gate: Option<EdgeWriteGuard>,
    outcome: Arc<Mutex<Option<LiteError>>>,
}

impl SourceCommitFinalizer for RemoteEdgePublication {
    /// A refresh error stays for the write, as
    /// [`RemoteEdgeRefresh::run_fencing`] leaves it. The edge gate drops after the gate.
    fn expose(self: Box<Self>, _commit: CommitId) -> PublishNotes {
        let mut notes = PublishNotes::new();
        if let Some(refresh) = &self.refresh
            && let Err(error) = refresh.run_noting(&self.fts, &mut notes)
        {
            *self.outcome.lock_or_recover() = Some(error);
        }
        notes.defer_drop(self);
        notes
    }

    fn abandon(self: Box<Self>) {}

    fn abort(self: Box<Self>, error: LiteError) -> LiteError {
        error
    }
}

#[cfg(feature = "sql")]
impl<S: StorageEngine> EdgeUnitHandles<'_, S> {
    fn remote_edge_refresh(&self, collection: &str, scope: RefreshScope) -> RemoteEdgeRefresh {
        RemoteEdgeRefresh {
            crdt: Arc::clone(self.crdt),
            csr: Arc::clone(self.csr),
            csr_published: Arc::clone(self.csr_published),
            csr_state: Arc::clone(self.csr_state),
            memory: self.graph_memory(),
            collection: collection.to_owned(),
            scope,
        }
    }

    /// Wait for and hold the edge gate of the graph collection whose edge
    /// rows CRDT collection `collection` holds. `None` for any other collection.
    pub(crate) async fn remote_edge_gate(&self, collection: &str) -> Option<EdgeWriteGuard> {
        match collection.strip_prefix(EDGE_CRDT_PREFIX) {
            Some(graph) => Some(self.gates.lock(graph).await),
            None => None,
        }
    }

    /// The refresh of the rows `changed` names. `None` for a collection
    /// that holds no edges, or an empty change.
    ///
    /// Graph deltas use the canonical `EdgeId` row keys produced by API and
    /// SQL edge units.
    pub(crate) fn remote_edge_delta(
        &self,
        collection: &str,
        changed: &BTreeSet<String>,
    ) -> Option<RemoteEdgeRefresh> {
        if !is_edge_collection(collection) || changed.is_empty() {
            return None;
        }
        let mut prior = Vec::with_capacity(changed.len());
        for id in changed {
            let Ok(edge) = id.parse::<nodedb_types::id::EdgeId>() else {
                // Older peers can supply noncanonical keys. Reconcile that collection once per delta.
                return Some(self.remote_edge_refresh(collection, RefreshScope::Whole));
            };
            prior.push((
                edge.src.as_str().to_string(),
                edge.label,
                edge.dst.as_str().to_string(),
                edge.edge_id,
            ));
        }
        let rows = changed.iter().cloned().collect();
        Some(self.remote_edge_refresh(collection, RefreshScope::Rows { rows, prior }))
    }

    /// The refresh of row `id`, whose edge before the write is `prior`.
    /// `None` for a collection that holds no edges.
    pub(crate) fn remote_edge_row(
        &self,
        collection: &str,
        id: &str,
        prior: Option<(String, String, String, String)>,
    ) -> Option<RemoteEdgeRefresh> {
        is_edge_collection(collection).then(|| {
            self.remote_edge_refresh(
                collection,
                RefreshScope::Rows {
                    rows: vec![id.to_owned()],
                    prior: prior.into_iter().collect(),
                },
            )
        })
    }

    /// The publication step that runs `refresh` once the write's batch
    /// commits. It holds `gate` until the batch resolves.
    pub(crate) fn remote_edge_publication(
        &self,
        refresh: Option<RemoteEdgeRefresh>,
        gate: Option<EdgeWriteGuard>,
    ) -> (Box<dyn SourceCommitFinalizer>, RemoteEdgeOutcome) {
        let outcome = Arc::new(Mutex::new(None));
        let publication = RemoteEdgePublication {
            refresh,
            fts: Arc::clone(self.admission),
            _gate: gate,
            outcome: Arc::clone(&outcome),
        };
        (Box::new(publication), RemoteEdgeOutcome(outcome))
    }
}

impl<S: StorageEngine> NodeDbLite<S> {
    /// Replace adjacency from current remote rows while the collection's edge gate remains held.
    #[cfg(not(target_arch = "wasm32"))]
    pub(crate) fn refresh_remote_edge_index(&self, collection: &str) -> NodeDbResult<()> {
        let refresh = RemoteEdgeRefresh {
            crdt: Arc::clone(&self.crdt),
            csr: Arc::clone(&self.csr),
            csr_published: Arc::clone(&self.csr_published),
            csr_state: self.csr_state.clone(),
            memory: self.memory_for(nodedb_mem::EngineId::Graph),
            collection: collection.to_owned(),
            scope: RefreshScope::Whole,
        };
        Ok(refresh.run_fencing(&self.fts_state)?)
    }
}

/// Refuse an edge row whose `src`, `label` and `dst` disagree with its canonical key.
pub(crate) fn check_remote_edge_key(
    collection: &str,
    id: &str,
    edge: &(String, String, String),
) -> Result<(), LiteError> {
    if let Ok(key) = id.parse::<nodedb_types::id::EdgeId>()
        && (key.src.as_str() != edge.0 || key.label != edge.1 || key.dst.as_str() != edge.2)
    {
        return Err(LiteError::BadRequest {
            detail: format!(
                "remote edge row '{collection}'/'{id}' disagrees with its edge key: correct src, label, and dst before retrying"
            ),
        });
    }
    Ok(())
}

/// The live `(src, label, dst, edge_id)` of row `id`, read before a write
/// changes it. `None` for a collection that holds no edges, or a row without
/// an edge.
pub(crate) fn remote_edge_prior(
    crdt: &CrdtEngine,
    collection: &str,
    id: &str,
) -> Option<(String, String, String, String)> {
    if !is_edge_collection(collection) {
        return None;
    }
    crdt.read(collection, id)
        .and_then(|row| remote_edge_tuple(id, row))
        .map(RemoteEdge::into_prior)
}

/// The `(src, label, dst, edge_id, weight)` of an edge row. `None` for a row
/// without `src`, `label`, and `dst`.
fn remote_edge_tuple(id: &str, row: loro::LoroValue) -> Option<RemoteEdge> {
    let loro::LoroValue::Map(ref fields) = row else {
        return None;
    };
    let text = |name: &str| match fields.get(name) {
        Some(loro::LoroValue::String(value)) => Some(value.to_string()),
        _ => None,
    };
    let src = text("src")?;
    let label = text("label")?;
    let dst = text("dst")?;
    let edge_id = id
        .parse::<nodedb_types::id::EdgeId>()
        .map(|parsed| parsed.edge_id)
        .unwrap_or_default();
    let weight = crate::nodedb::convert::loro_row_fields(&row)
        .ok()
        .and_then(|map| map.get("weight").and_then(nodedb_graph::property_weight))
        .unwrap_or(1.0);
    Some(RemoteEdge {
        src,
        label,
        dst,
        edge_id,
        weight,
    })
}
