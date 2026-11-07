// SPDX-License-Identifier: Apache-2.0

//! Graph reads at a bitemporal cut, and the TemporalNeighbors and Algo
//! handlers.
//!
//! A read at a cut walks a CSR built from the edge history written by
//! `engine::graph::history`. The history key layout is:
//!
//!   `{collection}:{edge_key}:{system_from_8be}`
//!
//! The value is `{props_msgpack}{valid_from_ms_8be}{valid_until_ms_8be}
//! {system_to_8be}`. `system_from` and `system_to` are system-time
//! ordinals. `system_to == i64::MAX` means "still current".

use std::collections::{BTreeSet, HashMap};
use std::sync::{Arc, Mutex};

use nodedb_graph::params::{AlgoParams, GraphAlgorithm};
use nodedb_mem::ScopedMemory;
use nodedb_types::Namespace;
use nodedb_types::id::EdgeId;
use nodedb_types::result::QueryResult;

use crate::engine::graph::history::{self, EdgeValidTime, SYSTEM_TO_CURRENT, decode_valid_time};
use crate::engine::graph::index::CsrIndex;
use crate::error::LiteError;
use crate::storage::engine::StorageEngine;

use super::algorithms;

const TRAILER_LEN: usize = 8;

/// The CSR map of every graph collection, keyed by collection name.
pub type CsrMap = Arc<Mutex<HashMap<String, CsrIndex>>>;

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
    let names: BTreeSet<String> = match collection {
        Some(name) => BTreeSet::from([name.to_owned()]),
        None => {
            let mut names: BTreeSet<String> = history::bitemporal_collections(storage.as_ref())
                .await?
                .into_iter()
                .collect();
            let map = live.lock().map_err(|_| LiteError::LockPoisoned)?;
            names.extend(map.keys().cloned());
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
    let view = HashMap::from([(key.clone(), snapshot)]);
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
    let prefix = {
        let mut p = collection.as_bytes().to_vec();
        p.push(b':');
        p
    };

    let entries = storage
        .scan_prefix(Namespace::GraphHistory, &prefix)
        .await?;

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
            super::traversal::neighbors(&view, &key, node_id, labels, direction)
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
    let (view, _) =
        historical_view(storage, csr_map, memory, Some(&params.collection), cut).await?;
    algorithms::run_algo(&view, algorithm, params)
}

#[cfg(test)]
mod tests {
    use nodedb_types::value::Value;

    use super::*;

    /// The graph of `collection` at `cut`.
    async fn snapshot_at<S: StorageEngine>(
        storage: &Arc<S>,
        collection: &str,
        cut: HistoricalCut,
        memory: &ScopedMemory,
    ) -> CsrIndex {
        let mut snapshot = CsrIndex::new(memory.clone());
        add_edges_at(storage, collection, cut, &mut snapshot)
            .await
            .unwrap();
        snapshot
    }

    fn at(system_as_of: Option<i64>, valid_at_ms: Option<i64>) -> HistoricalCut {
        HistoricalCut {
            system_as_of,
            valid_at_ms,
        }
    }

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

        let snapshot = snapshot_at(&storage, "social", at(Some(2_000), None), &memory).await;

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

        for (instant, expected) in [(99, 0), (100, 1), (199, 1), (200, 0)] {
            let snapshot = snapshot_at(&storage, "social", at(None, Some(instant)), &memory).await;
            assert_eq!(
                snapshot
                    .neighbors("a", &[], nodedb_graph::Direction::Out)
                    .len(),
                expected,
                "valid at {instant}"
            );
        }
    }

    /// A shared harness: one bitemporal collection whose edge `a->b` lives
    /// in `[1_000, 5_000)` and edge `a->c` from 3_000 on.
    async fn history_fixture() -> (
        Arc<crate::storage::pagedb_storage::PagedbStorageMem>,
        CsrMap,
    ) {
        use crate::storage::pagedb_storage::PagedbStorageMem;

        let storage = Arc::new(PagedbStorageMem::open_in_memory().await.unwrap());
        history::set_bitemporal(storage.as_ref(), "social", true)
            .await
            .unwrap();
        let open = |from| EdgeValidTime::resolve(None, None, from).unwrap();
        let ops = [
            history::edge_insert_op("social", "a->b:E", &Value::Null, 1_000, open(1_000)).unwrap(),
            history::edge_insert_op("social", "a->c:E", &Value::Null, 3_000, open(3_000)).unwrap(),
        ];
        storage.batch_write(&ops).await.unwrap();
        let ended = history::edge_delete_ops(storage.as_ref(), "social", "a->b:E", 5_000)
            .await
            .unwrap();
        storage.batch_write(&ended).await.unwrap();
        (storage, Arc::new(Mutex::new(HashMap::new())))
    }

    #[tokio::test]
    async fn temporal_neighbors_read_the_edges_at_the_cut() {
        let (storage, live) = history_fixture().await;
        let memory = crate::query::graph_ops::test_memory();
        let read = |system_as_of| TemporalNeighborsParams {
            collection: "social",
            node_id: "a",
            edge_label: None,
            direction: nodedb_graph::Direction::Out,
            cut: Some(at(Some(system_as_of), None)),
        };
        let neighbors_at = |ordinal| {
            let (storage, live, memory) = (&storage, &live, &memory);
            async move {
                let result = temporal_neighbors(storage, live, memory, read(ordinal))
                    .await
                    .unwrap();
                let mut nodes: Vec<Value> = result.rows.into_iter().map(|r| r[1].clone()).collect();
                nodes.sort_by_key(|v| format!("{v:?}"));
                nodes
            }
        };
        assert!(neighbors_at(500).await.is_empty());
        assert_eq!(neighbors_at(2_000).await, vec![Value::String("b".into())]);
        assert_eq!(
            neighbors_at(4_000).await,
            vec![Value::String("b".into()), Value::String("c".into())]
        );
        assert_eq!(neighbors_at(5_000).await, vec![Value::String("c".into())]);
    }

    #[tokio::test]
    async fn a_cut_on_a_plain_collection_is_refused() {
        use crate::storage::pagedb_storage::PagedbStorageMem;

        let storage = Arc::new(PagedbStorageMem::open_in_memory().await.unwrap());
        let live: CsrMap = Arc::new(Mutex::new(HashMap::new()));
        let memory = crate::query::graph_ops::test_memory();
        let result =
            historical_view(&storage, &live, &memory, Some("plain"), at(Some(1), None)).await;
        assert!(matches!(result, Err(LiteError::Unsupported { .. })));
    }

    #[tokio::test]
    async fn an_algorithm_runs_over_the_graph_at_the_cut() {
        let (storage, live) = history_fixture().await;
        let memory = crate::query::graph_ops::test_memory();
        let params = AlgoParams {
            collection: "social".into(),
            ..AlgoParams::default()
        };
        let degree_rows = |ordinal| {
            let (storage, live, memory, params) = (&storage, &live, &memory, &params);
            async move {
                algorithm_at(
                    storage,
                    live,
                    memory,
                    GraphAlgorithm::Degree,
                    params,
                    Some(at(Some(ordinal), None)),
                )
                .await
                .unwrap()
                .rows
                .len()
            }
        };
        // Before any edge the graph holds no node; at 4_000 it holds a, b, c.
        assert_eq!(degree_rows(500).await, 0);
        assert_eq!(degree_rows(4_000).await, 3);
        // At 5_000 the edge a->b has ended, so only a and c remain.
        assert_eq!(degree_rows(5_000).await, 2);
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
