// SPDX-License-Identifier: Apache-2.0

//! Remote edge adjacency maintenance under the shared graph write gate.
//!
//! A remote write to an `__edges__` collection refreshes the CSR from the
//! committed rows. The refresh runs as the last step of the write's source
//! publication, so the CSR changes only after the rows are durable and live.

use std::collections::{BTreeSet, HashMap};
use std::sync::{Arc, Mutex};

use nodedb_mem::ScopedMemory;
use nodedb_types::error::{NodeDbError, NodeDbResult};

use crate::engine::crdt::CrdtEngine;
use crate::engine::fts::FtsState;
use crate::engine::graph::index::CsrIndex;
use crate::error::LiteError;
use crate::nodedb::graph_edges::EdgeWriteGuard;
use crate::nodedb::{LockExt, NodeDbLite};
use crate::query::document_ops::source_commit::SourceCommitFinalizer;
use crate::storage::engine::StorageEngine;

/// The CSR refresh of one remote write to an `__edges__` collection.
pub(crate) struct RemoteEdgeRefresh {
    crdt: Arc<Mutex<CrdtEngine>>,
    csr: Arc<Mutex<HashMap<String, CsrIndex>>>,
    memory: ScopedMemory,
    /// The `__edges__` CRDT collection.
    collection: String,
    scope: RefreshScope,
}

/// The rows a refresh reads.
enum RefreshScope {
    /// The rows a write changed, and the edges they held before it.
    Rows {
        rows: Vec<String>,
        prior: Vec<(String, String, String)>,
    },
    /// Every row of the collection.
    Whole,
}

/// Why a refresh leaves the CSR short of the committed rows.
enum RefreshError {
    /// A row disagrees with its edge key. The CSR skips that row.
    Refused(NodeDbError),
    /// The CSR refused an edge of a committed row.
    Diverged(NodeDbError),
}

impl RefreshError {
    fn into_error(self) -> NodeDbError {
        match self {
            Self::Refused(error) | Self::Diverged(error) => error,
        }
    }
}

impl RemoteEdgeRefresh {
    /// Bring the CSR of the graph collection in line with the live rows.
    fn run(&self) -> Result<(), RefreshError> {
        let Some(graph) = self.collection.strip_prefix("__edges__") else {
            return Ok(());
        };
        match &self.scope {
            RefreshScope::Rows { rows, prior } => self.run_rows(graph, rows, prior),
            RefreshScope::Whole => self.run_whole(graph),
        }
    }

    fn run_rows(
        &self,
        graph: &str,
        rows: &[String],
        prior: &[(String, String, String)],
    ) -> Result<(), RefreshError> {
        let collection = self.collection.as_str();
        let crdt = self.crdt.lock_or_recover();
        let mut current = Vec::new();
        let mut refused = None;
        for id in rows {
            let Some(edge) = crdt.read(collection, id).and_then(remote_edge_tuple) else {
                continue;
            };
            match check_remote_edge_key(collection, id, &edge) {
                Ok(()) => current.push(edge),
                Err(error) => {
                    refused.get_or_insert(error);
                }
            }
        }
        let mut indices = self.csr.lock_or_recover();
        let index = indices
            .entry(graph.to_string())
            .or_insert_with(|| CsrIndex::new(self.memory.clone()));
        for (src, label, dst) in prior {
            index.remove_edge(src, label, dst);
        }
        for (src, label, dst) in current {
            index.add_edge(&src, &label, &dst).map_err(|error| {
                let message = format!("remote edge adjacency rejected '{collection}' ({src})-[{label}]->({dst}): {error}; correct the remote edge and retry");
                RefreshError::Diverged(NodeDbError::from_wire(
                    NodeDbError::from(LiteError::from(error)).code(),
                    message,
                ))
            })?;
        }
        refused.map_or(Ok(()), |error| Err(RefreshError::Refused(error)))
    }

    fn run_whole(&self, graph: &str) -> Result<(), RefreshError> {
        let collection = self.collection.as_str();
        let mut index = CsrIndex::new(self.memory.clone());
        let crdt = self.crdt.lock_or_recover();
        let mut refused = None;
        for id in crdt.list_ids(collection) {
            let Some(row) = crdt.read(collection, &id) else {
                continue;
            };
            let Some(edge) = remote_edge_tuple(row) else {
                continue;
            };
            if let Err(error) = check_remote_edge_key(collection, &id, &edge) {
                refused.get_or_insert(error);
                continue;
            }
            let (src, label, dst) = edge;
            index.add_edge(&src, &label, &dst).map_err(|error| {
                let message = format!("remote edge adjacency rejected '{collection}'/'{id}': {error}; correct the remote edge and retry");
                RefreshError::Diverged(NodeDbError::from_wire(
                    NodeDbError::from(LiteError::from(error)).code(),
                    message,
                ))
            })?;
        }
        self.csr.lock_or_recover().insert(graph.to_string(), index);
        refused.map_or(Ok(()), |error| Err(RefreshError::Refused(error)))
    }
}

/// The error a remote edge refresh left for its write, if any.
pub(crate) struct RemoteEdgeOutcome(Arc<Mutex<Option<NodeDbError>>>);

impl RemoteEdgeOutcome {
    /// The write's result once its source commit returns.
    pub(crate) fn into_result(self) -> NodeDbResult<()> {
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
    outcome: Arc<Mutex<Option<NodeDbError>>>,
}

impl SourceCommitFinalizer for RemoteEdgePublication {
    /// A refused row leaves its error for the write. A CSR refusal leaves
    /// the CSR behind the durable rows, so it also fences source commits
    /// until the database reopens.
    fn commit(self: Box<Self>) {
        let Some(refresh) = &self.refresh else {
            return;
        };
        let error = match refresh.run() {
            Ok(()) => return,
            Err(RefreshError::Refused(error)) => error,
            Err(RefreshError::Diverged(error)) => {
                let detail = format!(
                    "the graph index refused a committed remote edge: {error}. Reopen the database before writing"
                );
                tracing::error!(%detail, "fenced source commits after a graph index refusal");
                self.fts.commits.fence(detail);
                error
            }
        };
        *self.outcome.lock_or_recover() = Some(error);
    }

    fn abandon(self: Box<Self>) {}

    fn abort(self: Box<Self>, error: LiteError) -> LiteError {
        error
    }
}

impl<S: StorageEngine> NodeDbLite<S> {
    fn remote_edge_refresh(&self, collection: &str, scope: RefreshScope) -> RemoteEdgeRefresh {
        RemoteEdgeRefresh {
            crdt: Arc::clone(&self.crdt),
            csr: Arc::clone(&self.csr),
            memory: self.memory_for(nodedb_mem::EngineId::Graph),
            collection: collection.to_owned(),
            scope,
        }
    }

    /// The refresh of the rows `changed` names. `None` for a collection
    /// that holds no edges, or an empty change.
    ///
    /// Graph deltas use the canonical `EdgeId` row keys produced by API and
    /// SQL edge units.
    pub(super) fn remote_edge_delta(
        &self,
        collection: &str,
        changed: &BTreeSet<String>,
    ) -> Option<RemoteEdgeRefresh> {
        if !collection.starts_with("__edges__") || changed.is_empty() {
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
            ));
        }
        let rows = changed.iter().cloned().collect();
        Some(self.remote_edge_refresh(collection, RefreshScope::Rows { rows, prior }))
    }

    /// The refresh of row `id`, whose edge before the write is `prior`.
    /// `None` for a collection that holds no edges.
    pub(super) fn remote_edge_row(
        &self,
        collection: &str,
        id: &str,
        prior: Option<(String, String, String)>,
    ) -> Option<RemoteEdgeRefresh> {
        collection.starts_with("__edges__").then(|| {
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
    pub(super) fn remote_edge_publication(
        &self,
        refresh: Option<RemoteEdgeRefresh>,
        gate: Option<EdgeWriteGuard>,
    ) -> (Box<dyn SourceCommitFinalizer>, RemoteEdgeOutcome) {
        let outcome = Arc::new(Mutex::new(None));
        let publication = RemoteEdgePublication {
            refresh,
            fts: Arc::clone(&self.fts_state),
            _gate: gate,
            outcome: Arc::clone(&outcome),
        };
        (Box::new(publication), RemoteEdgeOutcome(outcome))
    }

    /// Replace adjacency from current remote rows while the collection's edge gate remains held.
    pub(crate) fn refresh_remote_edge_index(&self, collection: &str) -> NodeDbResult<()> {
        self.remote_edge_refresh(collection, RefreshScope::Whole)
            .run()
            .map_err(RefreshError::into_error)
    }
}

pub(crate) fn check_remote_edge_key(
    collection: &str,
    id: &str,
    edge: &(String, String, String),
) -> NodeDbResult<()> {
    if let Ok(key) = id.parse::<nodedb_types::id::EdgeId>()
        && (key.src.as_str() != edge.0 || key.label != edge.1 || key.dst.as_str() != edge.2)
    {
        return Err(NodeDbError::bad_request(format!(
            "remote edge row '{collection}'/'{id}' disagrees with its edge key: correct src, label, and dst before retrying"
        )));
    }
    Ok(())
}

pub(super) fn remote_edge_tuple(row: loro::LoroValue) -> Option<(String, String, String)> {
    let loro::LoroValue::Map(fields) = row else {
        return None;
    };
    let text = |name: &str| match fields.get(name) {
        Some(loro::LoroValue::String(value)) => Some(value.to_string()),
        _ => None,
    };
    Some((text("src")?, text("label")?, text("dst")?))
}
