// SPDX-License-Identifier: Apache-2.0

//! Remote edge adjacency maintenance under the shared graph write gate.

use nodedb_types::error::{NodeDbError, NodeDbResult};

use crate::nodedb::{LockExt, NodeDbLite};
use crate::storage::engine::StorageEngine;

impl<S: StorageEngine> NodeDbLite<S> {
    /// Graph deltas use the canonical `EdgeId` row keys produced by API and SQL edge units.
    pub(super) fn refresh_remote_edge_delta(
        &self,
        collection: &str,
        changed: &std::collections::BTreeSet<String>,
    ) -> NodeDbResult<()> {
        if !collection.starts_with("__edges__") || changed.is_empty() {
            return Ok(());
        }
        let mut prior = Vec::with_capacity(changed.len());
        for id in changed {
            let Ok(edge) = id.parse::<nodedb_types::id::EdgeId>() else {
                // Older peers can supply noncanonical keys. Reconcile that collection once per delta.
                return self.refresh_remote_edge_index(collection);
            };
            prior.push((
                edge.src.as_str().to_string(),
                edge.label,
                edge.dst.as_str().to_string(),
            ));
        }
        self.refresh_remote_edge_rows(collection, changed.iter().map(String::as_str), prior)
    }

    pub(super) fn refresh_remote_edge_rows<'a>(
        &self,
        collection: &str,
        rows: impl IntoIterator<Item = &'a str>,
        prior: Vec<(String, String, String)>,
    ) -> NodeDbResult<()> {
        let Some(graph) = collection.strip_prefix("__edges__") else {
            return Ok(());
        };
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
        let index = indices.entry(graph.to_string()).or_insert_with(|| {
            crate::engine::graph::index::CsrIndex::new(self.memory_for(nodedb_mem::EngineId::Graph))
        });
        for (src, label, dst) in prior {
            index.remove_edge(&src, &label, &dst);
        }
        for (src, label, dst) in current {
            index.add_edge(&src, &label, &dst).map_err(|error| {
                let message = format!("remote edge adjacency rejected '{collection}' ({src})-[{label}]->({dst}): {error}; correct the remote edge and retry");
                NodeDbError::from_wire(
                    NodeDbError::from(crate::error::LiteError::from(error)).code(),
                    message,
                )
            })?;
        }
        refused.map_or(Ok(()), Err)
    }

    /// Replace adjacency from current remote rows while the collection's edge gate remains held.
    pub(crate) fn refresh_remote_edge_index(&self, collection: &str) -> NodeDbResult<()> {
        let Some(graph) = collection.strip_prefix("__edges__") else {
            return Ok(());
        };
        let mut index = crate::engine::graph::index::CsrIndex::new(
            self.memory_for(nodedb_mem::EngineId::Graph),
        );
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
                NodeDbError::from_wire(
                    NodeDbError::from(crate::error::LiteError::from(error)).code(),
                    message,
                )
            })?;
        }
        self.csr.lock_or_recover().insert(graph.to_string(), index);
        refused.map_or(Ok(()), Err)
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
