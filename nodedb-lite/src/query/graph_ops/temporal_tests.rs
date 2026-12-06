// SPDX-License-Identifier: Apache-2.0

use std::sync::Mutex;

use nodedb_types::value::Value;

use super::*;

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

fn key(src: &str, dst: &str, label: &str) -> String {
    EdgeId::try_first(
        nodedb_types::id::NodeId::from_validated(src.to_string()),
        nodedb_types::id::NodeId::from_validated(dst.to_string()),
        label,
    )
    .unwrap()
    .to_string()
}

#[test]
fn a_history_edge_key_parses_as_an_edge_id() {
    let parsed = parse_history_edge_key("social", &key("carol", "dave", "LIKES")).unwrap();
    assert_eq!(
        parsed,
        ("carol".into(), "dave".into(), "LIKES".into(), String::new())
    );
    assert!(matches!(
        parse_history_edge_key("social", "alice->bob:KNOWS"),
        Err(LiteError::Corrupted { .. })
    ));
}

#[tokio::test]
async fn snapshot_reads_names_that_hold_separators() {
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

    let open = EdgeValidTime::resolve(None, None).unwrap();
    let ops = [
        history::edge_insert_op(
            "social",
            &key("alice", "b:o:b", "KNOWS:x"),
            &Value::Null,
            1_000,
            open,
        )
        .unwrap(),
        history::edge_insert_op(
            "social",
            &key("carol", "dave", "LIKES"),
            &Value::Null,
            1_000,
            open,
        )
        .unwrap(),
    ];
    storage.batch_write(&ops).await.unwrap();

    let snapshot = snapshot_at(&storage, "social", at(Some(2_000), None), &memory).await;

    assert_eq!(
        snapshot.neighbors("alice", &[], nodedb_graph::Direction::Out),
        vec![("KNOWS:x".to_string(), "b:o:b".to_string())]
    );
    assert_eq!(
        snapshot.neighbors("carol", &[], nodedb_graph::Direction::Out),
        vec![("LIKES".to_string(), "dave".to_string())]
    );
}

#[tokio::test]
async fn snapshot_filters_on_valid_time() {
    use crate::storage::pagedb_storage::PagedbStorageMem;

    let storage = Arc::new(PagedbStorageMem::open_in_memory().await.unwrap());
    let memory = crate::query::graph_ops::test_memory();
    let valid = EdgeValidTime::resolve(Some(100), Some(200)).unwrap();
    let op =
        history::edge_insert_op("social", &key("a", "b", "E"), &Value::Null, 1_000, valid).unwrap();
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

async fn history_fixture() -> (
    Arc<crate::storage::pagedb_storage::PagedbStorageMem>,
    CsrMap,
) {
    use crate::storage::pagedb_storage::PagedbStorageMem;

    let storage = Arc::new(PagedbStorageMem::open_in_memory().await.unwrap());
    history::set_bitemporal(storage.as_ref(), "social", true)
        .await
        .unwrap();
    let open = EdgeValidTime::resolve(None, None).unwrap();
    let (ab, ac) = (key("a", "b", "E"), key("a", "c", "E"));
    let ops = [
        history::edge_insert_op("social", &ab, &Value::Null, 1_000, open).unwrap(),
        history::edge_insert_op("social", &ac, &Value::Null, 3_000, open).unwrap(),
    ];
    storage.batch_write(&ops).await.unwrap();
    let ended = history::edge_delete_ops(storage.as_ref(), "social", &ab, 5_000)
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
    let result = historical_view(&storage, &live, &memory, Some("plain"), at(Some(1), None)).await;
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
    assert_eq!(degree_rows(500).await, 0);
    assert_eq!(degree_rows(4_000).await, 3);
    assert_eq!(degree_rows(5_000).await, 2);
}

#[test]
fn decode_system_to_max() {
    let sentinel = i64::MAX as u64;
    let mut val = vec![0u8; 8];
    val.extend_from_slice(&sentinel.to_be_bytes());
    assert_eq!(decode_system_to(&val), Some(i64::MAX));
}
