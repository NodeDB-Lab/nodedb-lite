// SPDX-License-Identifier: Apache-2.0

//! EdgePut, EdgePutBatch, EdgeDelete, EdgeDeleteBatch handlers.
//!
//! Each handler writes its edges as one unit. Every check, history read and
//! history encoding runs first, then the CSR pass, then one atomic storage
//! batch that holds the edge store rows and their history rows. A failed
//! batch reverts the CSR pass, so no edge is written or removed.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};

use nodedb_mem::ScopedMemory;
use nodedb_physical::physical_plan::BatchEdge;
use nodedb_types::Namespace;
use nodedb_types::result::QueryResult;
use nodedb_types::value::Value;

use crate::engine::graph::csr_unit::{CsrChange, CsrPass, apply_csr_pass, revert_csr_pass};
use crate::engine::graph::edge_storage::{edge_store_key, edge_to_value};
use crate::engine::graph::history::{self, EdgeValidTime};
use crate::engine::graph::index::CsrIndex;
use crate::error::LiteError;
use crate::runtime::next_system_ordinal;
use crate::storage::engine::{StorageEngine, WriteOp};

type CsrMap = Arc<Mutex<HashMap<String, CsrIndex>>>;

/// One edge of a put: its identity, its MessagePack properties, and the
/// valid time it names.
pub struct EdgePutArgs<'a> {
    pub collection: &'a str,
    pub src_id: &'a str,
    pub label: &'a str,
    pub dst_id: &'a str,
    pub properties: &'a [u8],
    /// Start of the valid time. `None` takes the write's time.
    pub valid_from_ms: Option<i64>,
    /// Exclusive end of the valid time. `None` leaves it open.
    pub valid_until_ms: Option<i64>,
}

/// One edge of a delete: `(collection, src, label, dst)`.
type EdgeTarget<'a> = (&'a str, &'a str, &'a str, &'a str);

/// The CSR changes of one unit, per collection, in the order applied.
type UnitChanges<'a> = Vec<(&'a str, Vec<CsrChange<'a>>)>;

/// Handle `GraphOp::EdgePut`.
pub async fn edge_put<S: StorageEngine>(
    storage: &Arc<S>,
    csr_map: &CsrMap,
    memory: &ScopedMemory,
    args: EdgePutArgs<'_>,
) -> Result<QueryResult, LiteError> {
    let written = put_edges(storage, csr_map, memory, std::slice::from_ref(&args)).await?;
    Ok(affected(written, "INSERT"))
}

/// Handle `GraphOp::EdgePutBatch`.
pub async fn edge_put_batch<S: StorageEngine>(
    storage: &Arc<S>,
    csr_map: &CsrMap,
    memory: &ScopedMemory,
    edges: &[BatchEdge],
) -> Result<QueryResult, LiteError> {
    if edges.is_empty() {
        return Ok(QueryResult::empty());
    }
    let args: Vec<EdgePutArgs<'_>> = edges
        .iter()
        .map(|e| EdgePutArgs {
            collection: e.collection.as_str(),
            src_id: &e.src_id,
            label: &e.label,
            dst_id: &e.dst_id,
            properties: &e.properties,
            valid_from_ms: e.valid_from_ms,
            valid_until_ms: e.valid_until_ms,
        })
        .collect();
    let written = put_edges(storage, csr_map, memory, &args).await?;
    Ok(affected(written, "INSERT"))
}

/// Handle `GraphOp::EdgeDelete`.
pub async fn edge_delete<S: StorageEngine>(
    storage: &Arc<S>,
    csr_map: &CsrMap,
    collection: &str,
    src_id: &str,
    label: &str,
    dst_id: &str,
) -> Result<QueryResult, LiteError> {
    let removed = delete_edges(storage, csr_map, &[(collection, src_id, label, dst_id)]).await?;
    Ok(affected(removed, "DELETE"))
}

/// Handle `GraphOp::EdgeDeleteBatch`.
pub async fn edge_delete_batch<S: StorageEngine>(
    storage: &Arc<S>,
    csr_map: &CsrMap,
    edges: &[BatchEdge],
) -> Result<QueryResult, LiteError> {
    if edges.is_empty() {
        return Ok(QueryResult::empty());
    }
    let targets: Vec<EdgeTarget<'_>> = edges
        .iter()
        .map(|e| {
            (
                e.collection.as_str(),
                e.src_id.as_str(),
                e.label.as_str(),
                e.dst_id.as_str(),
            )
        })
        .collect();
    let removed = delete_edges(storage, csr_map, &targets).await?;
    Ok(affected(removed, "DELETE"))
}

/// Write `edges` as one unit. Returns the edges written.
async fn put_edges<S: StorageEngine>(
    storage: &Arc<S>,
    csr_map: &CsrMap,
    memory: &ScopedMemory,
    edges: &[EdgePutArgs<'_>],
) -> Result<u64, LiteError> {
    let ts = next_system_ordinal();
    let bitemporal = bitemporal_collections(storage, edges.iter().map(|e| e.collection)).await?;
    let mut write_ops: Vec<WriteOp> = Vec::with_capacity(edges.len() * 2);
    for e in edges {
        let valid = EdgeValidTime::resolve(e.valid_from_ms, e.valid_until_ms, ts)?;
        write_ops.push(WriteOp::Put {
            ns: Namespace::Graph,
            key: edge_store_key(e.collection, e.src_id, e.label, e.dst_id),
            value: edge_to_value(e.collection, e.src_id, e.label, e.dst_id, e.properties)?,
        });
        if bitemporal.contains(e.collection) {
            write_ops.push(history::edge_insert_op(
                e.collection,
                &history_edge_key(e.src_id, e.label, e.dst_id),
                &Value::Bytes(e.properties.to_vec()),
                ts,
                valid,
            )?);
        } else if e.valid_from_ms.is_some() {
            return Err(LiteError::Unsupported {
                detail: format!(
                    "GRAPH INSERT EDGE: edge ({})-[{}]->({}) names a VALID_TIME, and graph \
                     collection '{}' is not bitemporal; Lite keeps edge valid time only in the \
                     history of a bitemporal collection",
                    e.src_id, e.label, e.dst_id, e.collection
                ),
            });
        }
    }

    let targets: Vec<EdgeTarget<'_>> = edges
        .iter()
        .map(|e| (e.collection, e.src_id, e.label, e.dst_id))
        .collect();
    let changes = csr_unit_pass(csr_map, &targets, Some(memory))?;
    if let Err(error) = storage.batch_write(&write_ops).await {
        return Err(revert_unit_pass(csr_map, changes, error));
    }
    Ok(edges.len() as u64)
}

/// Delete `edges` as one unit. Returns the edges that were live and are now
/// deleted. An edge named twice counts once.
async fn delete_edges<S: StorageEngine>(
    storage: &Arc<S>,
    csr_map: &CsrMap,
    edges: &[EdgeTarget<'_>],
) -> Result<u64, LiteError> {
    let mut seen: HashSet<EdgeTarget<'_>> = HashSet::with_capacity(edges.len());
    let targets: Vec<EdgeTarget<'_>> = edges.iter().copied().filter(|e| seen.insert(*e)).collect();
    let ts = next_system_ordinal();
    let bitemporal = bitemporal_collections(storage, targets.iter().map(|e| e.0)).await?;

    let mut live = 0u64;
    let mut write_ops: Vec<WriteOp> = Vec::with_capacity(targets.len());
    for &(collection, src, label, dst) in &targets {
        let key = edge_store_key(collection, src, label, dst);
        if storage.get(Namespace::Graph, &key).await?.is_some() {
            live += 1;
        }
        write_ops.push(WriteOp::Delete {
            ns: Namespace::Graph,
            key,
        });
        if bitemporal.contains(collection) {
            write_ops.extend(
                history::edge_delete_ops(
                    storage.as_ref(),
                    collection,
                    &history_edge_key(src, label, dst),
                    ts,
                )
                .await?,
            );
        }
    }

    let changes = csr_unit_pass(csr_map, &targets, None)?;
    if let Err(error) = storage.batch_write(&write_ops).await {
        return Err(revert_unit_pass(csr_map, changes, error));
    }
    Ok(live)
}

/// The collections of `collections` that keep bitemporal edge history.
async fn bitemporal_collections<'a, S: StorageEngine>(
    storage: &Arc<S>,
    collections: impl Iterator<Item = &'a str>,
) -> Result<HashSet<&'a str>, LiteError> {
    let mut checked: HashSet<&'a str> = HashSet::new();
    let mut bitemporal: HashSet<&'a str> = HashSet::new();
    for collection in collections {
        if checked.insert(collection)
            && history::is_bitemporal(storage.as_ref(), collection).await?
        {
            bitemporal.insert(collection);
        }
    }
    Ok(bitemporal)
}

/// Apply the CSR pass of a unit under one lock. `memory: Some` adds each
/// edge, creating its collection's index when absent. `None` removes each
/// edge. A refused edge reverts the edges changed before it.
fn csr_unit_pass<'a>(
    csr_map: &CsrMap,
    edges: &[EdgeTarget<'a>],
    memory: Option<&ScopedMemory>,
) -> Result<UnitChanges<'a>, LiteError> {
    let mut map = csr_map.lock().map_err(|_| LiteError::LockPoisoned)?;
    let mut done: UnitChanges<'a> = Vec::with_capacity(edges.len());
    for &(collection, src, label, dst) in edges {
        let (csr, pass) = match memory {
            Some(memory) => (
                Some(
                    map.entry(collection.to_string())
                        .or_insert_with(|| CsrIndex::new(memory.clone())),
                ),
                CsrPass::Add,
            ),
            None => (map.get_mut(collection), CsrPass::Remove),
        };
        let Some(csr) = csr else {
            continue;
        };
        match apply_csr_pass(csr, &[(src, label, dst)], pass) {
            Ok(changes) => done.push((collection, changes)),
            Err(error) => return Err(revert_locked(&mut map, done, error)),
        }
    }
    Ok(done)
}

/// Revert a unit's CSR pass after its storage batch failed, and return
/// `error`.
fn revert_unit_pass(csr_map: &CsrMap, changes: UnitChanges<'_>, error: LiteError) -> LiteError {
    match csr_map.lock() {
        Ok(mut map) => revert_locked(&mut map, changes, error),
        Err(_) => LiteError::Storage {
            detail: format!(
                "{error}; reverting the CSR pass failed: {}",
                LiteError::LockPoisoned
            ),
        },
    }
}

/// Revert `changes`, last collection first, and return `error`. A revert
/// that fails returns a storage error that names both.
fn revert_locked(
    map: &mut HashMap<String, CsrIndex>,
    changes: UnitChanges<'_>,
    error: LiteError,
) -> LiteError {
    let mut revert_errors: Vec<String> = Vec::new();
    for (collection, edges) in changes.into_iter().rev() {
        if let Some(csr) = map.get_mut(collection)
            && let Err(e) = revert_csr_pass(csr, edges)
        {
            revert_errors.push(e.to_string());
        }
    }
    if revert_errors.is_empty() {
        return error;
    }
    LiteError::Storage {
        detail: format!("{error}; {}", revert_errors.join("; ")),
    }
}

/// The edge key a SQL-path edge's history rows carry.
fn history_edge_key(src: &str, label: &str, dst: &str) -> String {
    format!("{src}->{dst}:{label}")
}

fn affected(rows_affected: u64, command: &str) -> QueryResult {
    QueryResult {
        columns: Vec::new(),
        rows: Vec::new(),
        rows_affected,
        command: Some(command.into()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn make_csr_map() -> CsrMap {
        Arc::new(Mutex::new(HashMap::new()))
    }

    #[test]
    fn edge_store_key_layout() {
        let k = edge_store_key("social", "alice", "KNOWS", "bob");
        // Must contain all four components separated by NUL.
        let s = String::from_utf8_lossy(&k);
        assert!(s.contains("social"));
        assert!(s.contains("alice"));
        assert!(s.contains("KNOWS"));
        assert!(s.contains("bob"));
    }

    #[test]
    fn csr_map_insert_and_lookup() {
        let memory = crate::query::graph_ops::test_memory();
        let map = make_csr_map();
        let mut locked = map.lock().unwrap();
        let csr = locked
            .entry("g".to_string())
            .or_insert_with(|| CsrIndex::new(memory.clone()));
        csr.add_edge("a", "E", "b").unwrap();
        assert!(csr.contains_node("a"));
        assert!(csr.contains_node("b"));
    }

    #[test]
    fn history_edge_key_has_no_space() {
        assert_eq!(history_edge_key("a", "E", "b"), "a->b:E");
    }

    #[test]
    fn a_reverted_unit_pass_leaves_the_csr_as_it_was() {
        let memory = crate::query::graph_ops::test_memory();
        let map = make_csr_map();
        let changes = csr_unit_pass(
            &map,
            &[("g", "a", "E", "b"), ("h", "c", "E", "d")],
            Some(&memory),
        )
        .unwrap();
        let error = revert_unit_pass(
            &map,
            changes,
            LiteError::Storage {
                detail: "injected".into(),
            },
        );
        assert!(matches!(error, LiteError::Storage { detail } if detail == "injected"));
        let locked = map.lock().unwrap();
        for (collection, src, dst) in [("g", "a", "b"), ("h", "c", "d")] {
            assert!(
                locked[collection]
                    .edge_weight_in_collection(src, "E", dst, "")
                    .is_none()
            );
        }
    }
}
