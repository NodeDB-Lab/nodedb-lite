// SPDX-License-Identifier: Apache-2.0

//! TemporalNeighbors and TemporalAlgorithm handlers.
//!
//! Both variants operate on bitemporal edge history written by
//! `engine::graph::history`. The history key layout is:
//!
//!   `{collection}:{edge_key}:{system_from_8be}`
//!
//! The value is `{props_msgpack}{valid_from_ms_8be}{valid_until_ms_8be}
//! {system_to_8be}`. `system_from` and `system_to` are system-time
//! ordinals. `system_to == i64::MAX` means "still current".

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use nodedb_graph::params::{AlgoParams, GraphAlgorithm};
use nodedb_mem::ScopedMemory;
use nodedb_types::Namespace;
use nodedb_types::id::EdgeId;
use nodedb_types::result::QueryResult;
use nodedb_types::value::Value;

use crate::engine::graph::history::{self, EdgeValidTime, SYSTEM_TO_CURRENT, decode_valid_time};
use crate::engine::graph::index::CsrIndex;
use crate::error::LiteError;
use crate::storage::engine::StorageEngine;

use super::algorithms;

const TRAILER_LEN: usize = 8;

/// Decode the `system_to` ordinal trailer from a raw history value.
fn decode_system_to(value: &[u8]) -> Option<i64> {
    if value.len() < TRAILER_LEN {
        return None;
    }
    let bytes: [u8; 8] = value[value.len() - TRAILER_LEN..].try_into().ok()?;
    Some(u64::from_be_bytes(bytes) as i64)
}

/// Parse an edge key of the form `{src}->{dst}:{label}` into components.
fn parse_edge_key(edge_key: &str) -> Option<(&str, &str, &str)> {
    // Format: "{src}->{dst}:{label}"
    let arrow_pos = edge_key.find("->")?;
    let src = &edge_key[..arrow_pos];
    let rest = &edge_key[arrow_pos + 2..];
    let colon_pos = rest.rfind(':')?;
    let dst = &rest[..colon_pos];
    let label = &rest[colon_pos + 1..];
    Some((src, dst, label))
}

/// Parse a history edge key into owned `(src, dst, label)`.
///
/// History rows carry one of two edge-key forms. The `NodeDb` trait and
/// batch paths write the `EdgeId` display form. The SQL path writes
/// `{src}->{dst}:{label}`. The `EdgeId` form is length-prefixed, so it is
/// tried first.
fn parse_history_edge_key(edge_key: &str) -> Option<(String, String, String)> {
    if let Ok(id) = edge_key.parse::<EdgeId>() {
        return Some((
            id.src.as_str().to_owned(),
            id.dst.as_str().to_owned(),
            id.label,
        ));
    }
    parse_edge_key(edge_key)
        .map(|(src, dst, label)| (src.to_owned(), dst.to_owned(), label.to_owned()))
}

/// Build a snapshot CSR from history at a system-time and valid-time cut.
///
/// Reads all edge history for `collection` and keeps each edge's latest
/// version visible at the system cut: `system_from <= as_of < system_to`.
/// `system_as_of` is a system-time ordinal. `None` keeps each edge's
/// current version. The edge enters the snapshot when that version's valid
/// time holds `valid_at_ms`. `valid_at_ms: None` applies no valid-time filter.
async fn build_temporal_snapshot<S: StorageEngine>(
    storage: &Arc<S>,
    collection: &str,
    system_as_of: Option<i64>,
    valid_at_ms: Option<i64>,
    memory: &ScopedMemory,
) -> Result<CsrIndex, LiteError> {
    let prefix = {
        let mut p = collection.as_bytes().to_vec();
        p.push(b':');
        p
    };

    let entries = storage
        .scan_prefix(Namespace::GraphHistory, &prefix)
        .await?;

    let mut snapshot = CsrIndex::new(memory.clone());

    // Group by edge key (strip the collection prefix, the `:` separator, and
    // the trailing 8-byte timestamp).
    // Key layout: `{collection}:{edge_key}:{system_from_8be}`.
    // We need to find the most recent version of each edge that is visible at as_of.

    struct EdgeVersion {
        system_from: i64,
        valid: Option<EdgeValidTime>,
        src: String,
        dst: String,
        label: String,
    }

    let mut edge_map: HashMap<String, EdgeVersion> = HashMap::new();

    for (raw_key, raw_val) in &entries {
        // Raw key is bytes. Skip the collection prefix (len + 1 for ':').
        // The rest is `{edge_key}:{system_from_8be}`: a non-empty edge key,
        // one `:` separator, then the 8-byte timestamp.
        let key_after_prefix = &raw_key[collection.len() + 1..];
        if key_after_prefix.len() < TRAILER_LEN + 2 {
            continue;
        }
        let separator_at = key_after_prefix.len() - TRAILER_LEN - 1;
        if key_after_prefix[separator_at] != b':' {
            continue;
        }
        let edge_key_bytes = &key_after_prefix[..separator_at];
        let from_bytes: [u8; 8] = key_after_prefix[key_after_prefix.len() - TRAILER_LEN..]
            .try_into()
            .unwrap_or([0; 8]);
        let system_from = u64::from_be_bytes(from_bytes) as i64;

        let system_to = decode_system_to(raw_val).unwrap_or(i64::MAX);
        let visible = match system_as_of {
            // The window is closed-open: system_from <= as_of < system_to.
            Some(as_of) => system_from <= as_of && as_of < system_to,
            None => system_to == SYSTEM_TO_CURRENT as i64,
        };
        if !visible {
            continue;
        }

        let edge_key_str = String::from_utf8_lossy(edge_key_bytes).into_owned();

        // Keep only the most recent version visible at as_of.
        let keep = edge_map
            .get(&edge_key_str)
            .is_none_or(|ev| system_from > ev.system_from);

        if keep && let Some((src, dst, label)) = parse_history_edge_key(&edge_key_str) {
            let ev = EdgeVersion {
                system_from,
                valid: decode_valid_time(raw_val),
                src,
                dst,
                label,
            };
            edge_map.insert(edge_key_str, ev);
        }
    }

    for ev in edge_map.values() {
        // A row too short to hold a valid time holds no instant.
        let valid_holds = valid_at_ms.is_none_or(|at| ev.valid.is_some_and(|v| v.contains(at)));
        if !valid_holds {
            continue;
        }
        snapshot
            .add_edge(&ev.src, &ev.label, &ev.dst)
            .map_err(|e| LiteError::Storage {
                detail: format!(
                    "graph temporal snapshot of '{collection}' refused edge ({})-[{}]->({}): {e}",
                    ev.src, ev.label, ev.dst
                ),
            })?;
    }

    Ok(snapshot)
}

/// Grouped tail fields for `temporal_neighbors`, kept out of the argument
/// list to stay under clippy's argument-count lint.
pub struct TemporalNeighborsParams<'a> {
    pub collection: &'a str,
    pub node_id: &'a str,
    pub edge_label: Option<&'a str>,
    pub direction: nodedb_graph::Direction,
    /// The system-time ordinal of the cut. `None` reads the current edges.
    pub system_as_of: Option<i64>,
    pub valid_at_ms: Option<i64>,
}

/// Handle `GraphOp::TemporalNeighbors`.
pub async fn temporal_neighbors<S: StorageEngine>(
    storage: &Arc<S>,
    csr_map: &Arc<Mutex<HashMap<String, CsrIndex>>>,
    memory: &ScopedMemory,
    params: TemporalNeighborsParams<'_>,
) -> Result<QueryResult, LiteError> {
    let TemporalNeighborsParams {
        collection,
        node_id,
        edge_label,
        direction,
        system_as_of,
        valid_at_ms,
    } = params;

    // With no cut, the read is the current-state neighbors.
    if system_as_of.is_none() && valid_at_ms.is_none() {
        return super::traversal::neighbors(
            csr_map,
            collection,
            node_id,
            edge_label.as_slice(),
            direction,
        );
    }
    // Lite keeps edge valid time only in the history of a bitemporal
    // collection. A plain collection holds no valid time to read.
    if valid_at_ms.is_some() && !history::is_bitemporal(storage.as_ref(), collection).await? {
        return Err(LiteError::Unsupported {
            detail: format!(
                "AS OF VALID TIME on graph collection '{collection}': the collection is not \
                 bitemporal, and Lite keeps edge valid time only in the history of a \
                 bitemporal collection"
            ),
        });
    }

    let snapshot =
        build_temporal_snapshot(storage, collection, system_as_of, valid_at_ms, memory).await?;

    let nbrs = snapshot.neighbors(node_id, edge_label.as_slice(), direction);
    let columns = vec!["label".to_string(), "neighbor".to_string()];
    let rows = nbrs
        .into_iter()
        .map(|(lbl, nb)| vec![Value::String(lbl), Value::String(nb)])
        .collect();

    Ok(QueryResult {
        columns,
        rows,
        rows_affected: 0,
        command: None,
    })
}

/// Handle `GraphOp::TemporalAlgorithm`.
pub async fn temporal_algorithm<S: StorageEngine>(
    storage: &Arc<S>,
    csr_map: &Arc<Mutex<HashMap<String, CsrIndex>>>,
    memory: &ScopedMemory,
    algorithm: GraphAlgorithm,
    params: &AlgoParams,
    system_as_of: Option<i64>,
) -> Result<QueryResult, LiteError> {
    // When no as_of ordinal is provided, run against current-state CSR.
    let Some(as_of) = system_as_of else {
        return algorithms::run_algo(csr_map, algorithm, params);
    };

    let snapshot =
        build_temporal_snapshot(storage, &params.collection, Some(as_of), None, memory).await?;

    // Wrap snapshot in a temporary map so run_algo can borrow it.
    let mut tmp_map = HashMap::new();
    tmp_map.insert(params.collection.clone(), snapshot);
    let tmp_arc = Arc::new(Mutex::new(tmp_map));
    algorithms::run_algo(&tmp_arc, algorithm, params)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_edge_key_roundtrip() {
        let (src, dst, label) = parse_edge_key("alice->bob:KNOWS").unwrap();
        assert_eq!(src, "alice");
        assert_eq!(dst, "bob");
        assert_eq!(label, "KNOWS");
    }

    #[test]
    fn parse_edge_key_no_arrow() {
        assert!(parse_edge_key("alice_bob_KNOWS").is_none());
    }

    #[test]
    fn parse_history_edge_key_reads_both_forms() {
        let arrow = parse_history_edge_key("alice->bob:KNOWS").unwrap();
        assert_eq!(arrow, ("alice".into(), "bob".into(), "KNOWS".into()));

        let id = EdgeId::try_first(
            nodedb_types::id::NodeId::from_validated("carol".to_string()),
            nodedb_types::id::NodeId::from_validated("dave".to_string()),
            "LIKES",
        )
        .unwrap();
        let display = parse_history_edge_key(&id.to_string()).unwrap();
        assert_eq!(display, ("carol".into(), "dave".into(), "LIKES".into()));
    }

    /// History keys end in `:{system_from_8be}`. The snapshot must strip the
    /// separator with the timestamp, or every label reads as empty and every
    /// destination keeps a `:label` suffix.
    #[tokio::test]
    async fn snapshot_strips_separator_and_reads_both_key_forms() {
        use crate::config::LiteConfig;
        use crate::storage::pagedb_storage::PagedbStorageMem;

        let storage = Arc::new(PagedbStorageMem::open_in_memory().await.unwrap());
        let governor = Arc::new(
            nodedb_mem::MemoryGovernor::new(LiteConfig::default().to_governor_config()).unwrap(),
        );
        let memory = ScopedMemory::new(
            governor,
            nodedb_types::DatabaseId::DEFAULT,
            nodedb_types::TenantId::new(0),
            nodedb_mem::EngineId::Graph,
        );

        let id = EdgeId::try_first(
            nodedb_types::id::NodeId::from_validated("carol".to_string()),
            nodedb_types::id::NodeId::from_validated("dave".to_string()),
            "LIKES",
        )
        .unwrap();
        let open = EdgeValidTime::resolve(None, None, 1_000).unwrap();
        let ops = [
            history::edge_insert_op("social", "alice->bob:KNOWS", &Value::Null, 1_000, open)
                .unwrap(),
            history::edge_insert_op("social", &id.to_string(), &Value::Null, 1_000, open).unwrap(),
        ];
        storage.batch_write(&ops).await.unwrap();

        let snapshot = build_temporal_snapshot(&storage, "social", Some(2_000), None, &memory)
            .await
            .unwrap();

        assert_eq!(
            snapshot.neighbors("alice", &[], nodedb_graph::Direction::Out),
            vec![("KNOWS".to_string(), "bob".to_string())]
        );
        assert_eq!(
            snapshot.neighbors("carol", &[], nodedb_graph::Direction::Out),
            vec![("LIKES".to_string(), "dave".to_string())]
        );
    }

    /// The valid-time cut keeps an edge only while its valid time holds the
    /// instant. No system cut reads each edge's current version.
    #[tokio::test]
    async fn snapshot_filters_on_valid_time() {
        use crate::storage::pagedb_storage::PagedbStorageMem;

        let storage = Arc::new(PagedbStorageMem::open_in_memory().await.unwrap());
        let memory = crate::query::graph_ops::test_memory();
        let valid = EdgeValidTime::resolve(Some(100), Some(200), 1_000).unwrap();
        let op = history::edge_insert_op("social", "a->b:E", &Value::Null, 1_000, valid).unwrap();
        storage.batch_write(&[op]).await.unwrap();

        for (at, expected) in [(99, 0), (100, 1), (199, 1), (200, 0)] {
            let snapshot = build_temporal_snapshot(&storage, "social", None, Some(at), &memory)
                .await
                .unwrap();
            assert_eq!(
                snapshot
                    .neighbors("a", &[], nodedb_graph::Direction::Out)
                    .len(),
                expected,
                "valid at {at}"
            );
        }
    }

    #[test]
    fn decode_system_to_max() {
        // History stores i64::MAX cast to u64 as the "still current" sentinel.
        let sentinel = i64::MAX as u64;
        let mut val = vec![0u8; 8];
        val.extend_from_slice(&sentinel.to_be_bytes());
        assert_eq!(decode_system_to(&val), Some(i64::MAX));
    }
}
