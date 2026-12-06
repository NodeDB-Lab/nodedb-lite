// SPDX-License-Identifier: Apache-2.0

//! Graph reads at a bitemporal cut, and the TemporalNeighbors and Algo
//! handlers.
//!
//! A read at a cut walks a CSR built from the edge history written by
//! `engine::graph::history`, which owns the history key layout. Each row
//! names its edge by the `EdgeId` display form.
//!
//! The value is `{props_msgpack}{valid_from_ms_8be}{valid_until_ms_8be}
//! {system_to_8be}`. `system_from` and `system_to` are system-time
//! ordinals. `system_to == i64::MAX` means "still current".

use std::collections::{BTreeSet, HashMap};
use std::sync::{Arc, Mutex};

use nodedb_graph::params::{AlgoParams, GraphAlgorithm};
use nodedb_mem::ScopedMemory;
use nodedb_types::id::EdgeId;
use nodedb_types::result::QueryResult;

use crate::engine::graph::history::{self, EdgeValidTime, SYSTEM_TO_CURRENT, decode_valid_time};
use crate::engine::graph::index::CsrIndex;
pub(crate) use crate::engine::graph::published::CsrMap;
use crate::engine::graph::published::csr_collections_view;
use crate::error::LiteError;
use crate::storage::engine::StorageEngine;

use super::algorithms;

const TRAILER_LEN: usize = 8;

/// A historical cut of the graph on both temporal axes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HistoricalCut {
    /// The system-time ordinal of the cut. `None` reads each edge's current
    /// version.
    pub system_as_of: Option<i64>,
    /// Keep an edge only while its valid time holds this instant. `None`
    /// keeps every valid time.
    pub valid_at_ms: Option<i64>,
}

/// The CSR map a read at `cut` walks, and the key its graph sits under.
///
/// `collection: Some` builds that collection's graph. `None` builds one graph
/// of every graph collection, as Origin does. Every collection read must be
/// bitemporal: Lite keeps edge history only for a bitemporal collection.
pub async fn historical_view<S: StorageEngine>(
    storage: &Arc<S>,
    live: &CsrMap,
    memory: &ScopedMemory,
    collection: Option<&str>,
    cut: HistoricalCut,
) -> Result<(CsrMap, String), LiteError> {
    let scoped = crate::storage::snapshot_scope::scoped_pin();
    let names: BTreeSet<String> = match collection {
        Some(name) => {
            if let Some(pin) = &scoped {
                pin.check_collection(name)?;
            }
            BTreeSet::from([name.to_owned()])
        }
        None => {
            let mut names: BTreeSet<String> = history::bitemporal_collections(storage.as_ref())
                .await?
                .into_iter()
                .collect();
            names.extend(csr_collections_view(live)?.into_keys());
            if let Some(pin) = &scoped {
                for name in &names {
                    pin.check_collection(name)?;
                }
            }
            names
        }
    };
    let mut snapshot = CsrIndex::new(memory.clone());
    for name in &names {
        if !history::is_bitemporal(storage.as_ref(), name).await? {
            return Err(LiteError::Unsupported {
                detail: format!(
                    "a graph read at a bitemporal cut over collection '{name}': the \
                     collection is not bitemporal, and Lite keeps edge history only for a \
                     bitemporal collection"
                ),
            });
        }
        add_edges_at(storage, name, cut, &mut snapshot).await?;
    }
    let key = collection.unwrap_or_default().to_owned();
    let view = HashMap::from([(key.clone(), Arc::new(snapshot))]);
    Ok((Arc::new(Mutex::new(view)), key))
}

/// Decode the `system_to` ordinal trailer from a raw history value.
fn decode_system_to(value: &[u8]) -> Option<i64> {
    if value.len() < TRAILER_LEN {
        return None;
    }
    let bytes: [u8; 8] = value[value.len() - TRAILER_LEN..].try_into().ok()?;
    Some(u64::from_be_bytes(bytes) as i64)
}

/// The `(src, dst, label, edge_id)` of a history row's edge key. A key that
/// is not an `EdgeId` display form is a corrupted row.
fn parse_history_edge_key(
    collection: &str,
    edge_key: &str,
) -> Result<(String, String, String, String), LiteError> {
    let id = edge_key
        .parse::<EdgeId>()
        .map_err(|e| LiteError::Corrupted {
            detail: format!(
                "graph history of '{collection}': edge key '{}' is not an edge id: {e}",
                edge_key.escape_debug()
            ),
        })?;
    Ok((
        id.src.as_str().to_owned(),
        id.dst.as_str().to_owned(),
        id.label,
        id.edge_id,
    ))
}

/// Add to `snapshot` the edges of `collection` its history holds at `cut`.
///
/// Each edge contributes its latest version visible at the system cut:
/// `system_from <= as_of < system_to`. `cut.system_as_of: None` keeps each
/// edge's current version. The edge enters the snapshot when that version's
/// valid time holds `cut.valid_at_ms`. `valid_at_ms: None` applies no
/// valid-time filter.
async fn add_edges_at<S: StorageEngine>(
    storage: &Arc<S>,
    collection: &str,
    cut: HistoricalCut,
    snapshot: &mut CsrIndex,
) -> Result<(), LiteError> {
    let HistoricalCut {
        system_as_of,
        valid_at_ms,
    } = cut;
    // The most recent version of each edge that is visible at the cut.
    struct EdgeVersion {
        system_from: i64,
        valid: Option<EdgeValidTime>,
        src: String,
        dst: String,
        label: String,
        edge_id: String,
        weight: f64,
    }

    let mut edge_map: HashMap<String, EdgeVersion> = HashMap::new();

    for row in history::collection_rows(storage.as_ref(), collection).await? {
        let system_from = row.system_from;
        let system_to = decode_system_to(&row.value).unwrap_or(i64::MAX);
        let visible = match system_as_of {
            // The window is closed-open: system_from <= as_of < system_to.
            Some(as_of) => system_from <= as_of && as_of < system_to,
            None => system_to == SYSTEM_TO_CURRENT as i64,
        };
        if !visible {
            continue;
        }

        let keep = edge_map
            .get(&row.edge_key)
            .is_none_or(|ev| system_from > ev.system_from);
        if keep {
            let (src, dst, label, edge_id) = parse_history_edge_key(collection, &row.edge_key)?;
            let ev = EdgeVersion {
                system_from,
                valid: decode_valid_time(&row.value),
                src,
                dst,
                label,
                edge_id,
                weight: history::decode_weight(&row.value),
            };
            edge_map.insert(row.edge_key, ev);
        }
    }

    for ev in edge_map.values() {
        // A row too short to hold a valid time holds no instant.
        let valid_holds = valid_at_ms.is_none_or(|at| ev.valid.is_some_and(|v| v.contains(at)));
        if !valid_holds {
            continue;
        }
        snapshot
            .add_edge_weighted_with_id(&ev.src, &ev.label, &ev.dst, &ev.edge_id, ev.weight)
            .map_err(|e| LiteError::Storage {
                detail: format!(
                    "graph temporal snapshot of '{collection}' refused edge ({})-[{}]->({}): {e}",
                    ev.src, ev.label, ev.dst
                ),
            })?;
    }

    Ok(())
}

/// Grouped tail fields for `temporal_neighbors`, kept out of the argument
/// list to stay under clippy's argument-count lint.
pub struct TemporalNeighborsParams<'a> {
    pub collection: &'a str,
    pub node_id: &'a str,
    pub edge_label: Option<&'a str>,
    pub direction: nodedb_graph::Direction,
    /// The cut the read sees. `None` reads the live CSR.
    pub cut: Option<HistoricalCut>,
}

/// Handle `GraphOp::TemporalNeighbors`.
pub async fn temporal_neighbors<S: StorageEngine>(
    storage: &Arc<S>,
    csr_map: &CsrMap,
    memory: &ScopedMemory,
    params: TemporalNeighborsParams<'_>,
) -> Result<QueryResult, LiteError> {
    let TemporalNeighborsParams {
        collection,
        node_id,
        edge_label,
        direction,
        cut,
    } = params;
    let labels = edge_label.as_slice();
    match cut {
        None => super::traversal::neighbors(csr_map, collection, node_id, labels, direction),
        Some(cut) => {
            let (view, key) =
                historical_view(storage, csr_map, memory, Some(collection), cut).await?;
            let csr = view
                .lock()
                .map_err(|_| LiteError::LockPoisoned)?
                .get(&key)
                .cloned();
            super::traversal::neighbors_on(csr.as_deref(), node_id, labels, direction)
        }
    }
}

/// Handle `GraphOp::Algo`: run `algorithm` over `params.collection` at `cut`.
pub async fn algorithm_at<S: StorageEngine>(
    storage: &Arc<S>,
    csr_map: &CsrMap,
    memory: &ScopedMemory,
    algorithm: GraphAlgorithm,
    params: &AlgoParams,
    cut: Option<HistoricalCut>,
) -> Result<QueryResult, LiteError> {
    let Some(cut) = cut else {
        return algorithms::run_algo(csr_map, algorithm, params);
    };
    let (view, key) =
        historical_view(storage, csr_map, memory, Some(&params.collection), cut).await?;
    let csr = view
        .lock()
        .map_err(|_| LiteError::LockPoisoned)?
        .get(&key)
        .cloned();
    algorithms::run_algo_on(csr.as_deref(), algorithm, params)
}

#[cfg(test)]
#[path = "temporal_tests.rs"]
mod tests;
