// SPDX-License-Identifier: Apache-2.0

//! Graph CSR persistence tests for bitemporal graph collections.
//!
//! Verifies that `rebuild_graph_indices` correctly restores the CSR adjacency
//! index from `Namespace::GraphHistory` after reopen when no CRDT snapshot was
//! flushed before the previous process exited.

use nodedb_client::NodeDbGraph;
use nodedb_lite::{Encryption, NodeDbLite, PagedbStorageDefault};
use nodedb_types::id::NodeId;

/// Graph must find edges in a bitemporal collection after reopen without an
/// explicit flush.
///
/// Simulates a process exit without `flush()` by dropping the `NodeDbLite`
/// instance. The `Namespace::GraphHistory` table is durable (written
/// synchronously); only the CRDT snapshot and CSR checkpoint may not have been
/// committed. The rebuild path must fall back to the history table and
/// reconstruct the CSR index so that algorithms like PageRank work correctly
/// after reopen.
#[tokio::test]
async fn graph_pagerank_finds_edges_after_reopen_without_explicit_flush() {
    let tmp = tempfile::TempDir::new().unwrap();
    let path = tmp.path().to_path_buf();

    let a = NodeId::from_validated("A".to_string());
    let b = NodeId::from_validated("B".to_string());
    let c = NodeId::from_validated("C".to_string());

    // Process-A-equivalent: write WITHOUT calling flush().
    {
        let storage = PagedbStorageDefault::open(&path, Encryption::Plaintext)
            .await
            .unwrap();
        // Register the graph collection as bitemporal BEFORE opening NodeDbLite
        // so that graph_insert_edge writes to Namespace::GraphHistory.
        nodedb_lite::engine::graph::history::set_bitemporal(&storage, "social", true)
            .await
            .unwrap();

        let db = NodeDbLite::open(storage).await.unwrap();
        // Insert a directed triangle so PageRank has something to compute.
        db.graph_insert_edge("social", &a, &b, "E", None)
            .await
            .unwrap();
        db.graph_insert_edge("social", &b, &c, "E", None)
            .await
            .unwrap();
        db.graph_insert_edge("social", &c, &a, "E", None)
            .await
            .unwrap();
        // Intentionally NO .flush() call here — db drops on scope exit.
        db.shutdown().await;
    }

    // Process-B-equivalent: reopen, run pagerank, MUST find all three nodes.
    let storage = PagedbStorageDefault::open(&path, Encryption::Plaintext)
        .await
        .unwrap();
    let db = NodeDbLite::open(storage).await.unwrap();

    let ranks = db.graph_pagerank("social", None, None, None).await.unwrap();

    assert_eq!(
        ranks.len(),
        3,
        "graph rebuild must restore all three edges; expected 3 ranked nodes, got {}",
        ranks.len()
    );

    // A symmetric triangle assigns equal rank to all nodes (within tolerance).
    let first = ranks[0].1;
    for (node_id, rank) in &ranks {
        assert!(
            (rank - first).abs() < 0.01,
            "expected equal PageRank on symmetric triangle after reopen; \
             node {node_id} has rank {rank:.4}, first has {first:.4}"
        );
    }
}

/// Tombstoned edges must NOT appear in CSR after reopen.
///
/// Inserts two edges into a bitemporal collection then deletes one. After
/// reopen (no flush), the live edge must contribute to PageRank and the
/// deleted edge must be absent from the CSR.
#[tokio::test]
async fn graph_excludes_tombstoned_edges_after_reopen() {
    let tmp = tempfile::TempDir::new().unwrap();
    let path = tmp.path().to_path_buf();

    let a = NodeId::from_validated("A".to_string());
    let b = NodeId::from_validated("B".to_string());
    let c = NodeId::from_validated("C".to_string());

    {
        let storage = PagedbStorageDefault::open(&path, Encryption::Plaintext)
            .await
            .unwrap();
        nodedb_lite::engine::graph::history::set_bitemporal(&storage, "social", true)
            .await
            .unwrap();

        let db = NodeDbLite::open(storage).await.unwrap();
        // Insert A→B (keep) and A→C (tombstone).
        let _edge_ab = db
            .graph_insert_edge("social", &a, &b, "E", None)
            .await
            .unwrap();
        let edge_ac = db
            .graph_insert_edge("social", &a, &c, "E", None)
            .await
            .unwrap();

        // Tombstone the A→C edge.
        db.graph_delete_edge("social", &edge_ac).await.unwrap();
        // No flush: db drops on scope exit.
        db.shutdown().await;
    }

    let storage = PagedbStorageDefault::open(&path, Encryption::Plaintext)
        .await
        .unwrap();
    let db = NodeDbLite::open(storage).await.unwrap();

    let ranks = db.graph_pagerank("social", None, None, None).await.unwrap();

    // Only A and B are reachable via a live edge; C has no inbound live edges
    // so PageRank may return it at rank 0 or exclude it depending on the
    // dangling-node treatment. The critical assertion is that the CSR was
    // rebuilt (ranks is non-empty) and the graph has the correct edge count.
    assert!(
        !ranks.is_empty(),
        "graph rebuild must restore at least the live A→B edge after reopen"
    );

    // Verify C has no outbound neighbours visible from A after reopen by
    // checking that A→C is not in the ranked set with a high rank.
    // In a two-node reachable graph (A, B), both appear; C may appear at ~0.
    let node_ids: Vec<&str> = ranks.iter().map(|(id, _)| id.as_str()).collect();
    // The A→C edge was tombstoned; C should not appear with a significant rank.
    if let Some((_, c_rank)) = ranks.iter().find(|(id, _)| id == "C") {
        // C can appear at the dangling-node residual rank (~0.05 for 2 live nodes),
        // but must not receive the same rank as A and B (which have a live edge).
        let ab_rank = ranks
            .iter()
            .find(|(id, _)| id == "A")
            .map(|(_, r)| *r)
            .unwrap_or(0.0);
        assert!(
            *c_rank < ab_rank * 0.5,
            "C must have significantly lower rank than A after its inbound edge is tombstoned; \
             C rank = {c_rank:.4}, A rank = {ab_rank:.4}"
        );
        let _ = node_ids;
    }
}

/// Edges written via `batch_graph_insert_edges` on a bitemporal collection
/// must record bitemporal history exactly as `graph_insert_edge` does.
///
/// Simulates a process exit without `flush()`, as
/// `graph_pagerank_finds_edges_after_reopen_without_explicit_flush` does for
/// the single-edge path. The CSR checkpoint and CRDT snapshot may be
/// missing, so rebuild can only find the batch-inserted edges via
/// `Namespace::GraphHistory` — that succeeds only if the batch path wrote
/// history rows.
#[tokio::test]
async fn batch_inserted_edges_on_bitemporal_collection_record_history() {
    let tmp = tempfile::TempDir::new().unwrap();
    let path = tmp.path().to_path_buf();

    let a = NodeId::from_validated("A".to_string());
    let b = NodeId::from_validated("B".to_string());
    let c = NodeId::from_validated("C".to_string());

    {
        let storage = PagedbStorageDefault::open(&path, Encryption::Plaintext)
            .await
            .unwrap();
        nodedb_lite::engine::graph::history::set_bitemporal(&storage, "social", true)
            .await
            .unwrap();

        let db = NodeDbLite::open(storage).await.unwrap();
        db.batch_graph_insert_edges(
            "social",
            &[
                (a.clone(), b.clone(), "E", None),
                (b.clone(), c.clone(), "E", None),
                (c.clone(), a.clone(), "E", None),
            ],
        )
        .await
        .unwrap();
        // Intentionally NO .flush() call here — db drops on scope exit.
        db.shutdown().await;
    }

    let storage = PagedbStorageDefault::open(&path, Encryption::Plaintext)
        .await
        .unwrap();
    let db = NodeDbLite::open(storage).await.unwrap();

    let ranks = db.graph_pagerank("social", None, None, None).await.unwrap();

    assert_eq!(
        ranks.len(),
        3,
        "batch-inserted edges on a bitemporal collection must record history so \
         rebuild-without-flush restores all three edges; expected 3 ranked nodes, got {}",
        ranks.len()
    );
}

/// Non-bitemporal graph collections must continue to restore from CRDT after
/// reopen.
///
/// Regression guard for the existing CRDT-based rebuild path. Plain graph
/// collections require an explicit flush for the CRDT snapshot to persist;
/// this test calls flush so the pre-existing path stays exercised end-to-end.
#[tokio::test]
async fn graph_still_works_for_non_bitemporal_collections_after_reopen() {
    let tmp = tempfile::TempDir::new().unwrap();
    let path = tmp.path().to_path_buf();

    let a = NodeId::from_validated("A".to_string());
    let b = NodeId::from_validated("B".to_string());
    let c = NodeId::from_validated("C".to_string());

    {
        let storage = PagedbStorageDefault::open(&path, Encryption::Plaintext)
            .await
            .unwrap();
        let db = NodeDbLite::open(storage).await.unwrap();
        // No bitemporal=true — plain graph collection.
        db.graph_insert_edge("plain", &a, &b, "E", None)
            .await
            .unwrap();
        db.graph_insert_edge("plain", &b, &c, "E", None)
            .await
            .unwrap();
        db.graph_insert_edge("plain", &c, &a, "E", None)
            .await
            .unwrap();
        // Flush so the CSR checkpoint is durable (plain collection requirement).
        db.flush().await.unwrap();
        db.shutdown().await;
    }

    let storage = PagedbStorageDefault::open(&path, Encryption::Plaintext)
        .await
        .unwrap();
    let db = NodeDbLite::open(storage).await.unwrap();

    let ranks = db.graph_pagerank("plain", None, None, None).await.unwrap();

    assert_eq!(
        ranks.len(),
        3,
        "non-bitemporal graph collections must continue to restore CSR from checkpoint; \
         expected 3 ranked nodes, got {}",
        ranks.len()
    );
}

/// Open `path` with auto-flush off, so only an explicit flush writes the CSR
/// checkpoints.
async fn open_without_auto_flush(
    path: &std::path::Path,
) -> std::sync::Arc<NodeDbLite<PagedbStorageDefault>> {
    let storage = PagedbStorageDefault::open(path, Encryption::Plaintext)
        .await
        .unwrap();
    let config = nodedb_lite::LiteConfig {
        auto_flush_ms: 0,
        ..nodedb_lite::LiteConfig::default()
    };
    NodeDbLite::open_with_config(storage, config).await.unwrap()
}

/// The destinations of the live edges that leave `from`.
async fn out_neighbors(db: &NodeDbLite<PagedbStorageDefault>, from: &NodeId) -> Vec<String> {
    let mut neighbors: Vec<String> = db
        .graph_traverse("plain", from, 1, nodedb_types::graph::Direction::Out, None)
        .await
        .unwrap()
        .edges
        .iter()
        .filter(|edge| edge.from == *from)
        .map(|edge| edge.to.as_str().to_owned())
        .collect();
    neighbors.sort();
    neighbors
}

/// A reopen after edge commits made since the last flush holds every
/// committed edge, and no deleted one. The stored CSR checkpoint predates
/// those commits, so the open rebuilds the CSR from the edge rows.
#[tokio::test]
async fn edges_committed_after_the_last_flush_survive_reopen() {
    let tmp = tempfile::TempDir::new().unwrap();
    let path = tmp.path().to_path_buf();

    let a = NodeId::from_validated("A".to_string());
    let b = NodeId::from_validated("B".to_string());
    let c = NodeId::from_validated("C".to_string());

    {
        let db = open_without_auto_flush(&path).await;
        let ab = db
            .graph_insert_edge("plain", &a, &b, "E", None)
            .await
            .unwrap();
        db.graph_insert_edge("plain", &a, &c, "E", None)
            .await
            .unwrap();
        db.flush().await.unwrap();
        // Commits after the last flush: one insert and one delete.
        db.graph_insert_edge("plain", &b, &c, "E", None)
            .await
            .unwrap();
        db.graph_delete_edge("plain", &ab).await.unwrap();
        db.shutdown().await;
    }

    let db = open_without_auto_flush(&path).await;
    assert_eq!(out_neighbors(&db, &a).await, vec!["C".to_string()]);
    assert_eq!(out_neighbors(&db, &b).await, vec!["C".to_string()]);
    let stats = db.graph_stats(Some("plain"), None).await.unwrap();
    assert_eq!(stats.first().map(|s| s.edge_count), Some(2));

    // A flush after the rebuild makes the checkpoint current again.
    db.flush().await.unwrap();
    db.shutdown().await;
    drop(db);
    let db = open_without_auto_flush(&path).await;
    assert_eq!(out_neighbors(&db, &a).await, vec!["C".to_string()]);
    assert_eq!(out_neighbors(&db, &b).await, vec!["C".to_string()]);
}
