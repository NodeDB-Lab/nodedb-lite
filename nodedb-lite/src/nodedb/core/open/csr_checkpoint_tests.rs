// SPDX-License-Identifier: Apache-2.0

//! A reopen rebuilds the CSR when its stored checkpoints are behind the
//! committed edge rows, and keeps the node labels they hold.

use std::sync::Arc;

use nodedb_client::NodeDbGraph;
use nodedb_types::graph::Direction;
use nodedb_types::id::NodeId;

use crate::nodedb::LockExt;
use crate::query::txn::graph::StagedLabels;
use crate::{Encryption, LiteConfig, NodeDbLite, PagedbStorageDefault};

fn node(id: &str) -> NodeId {
    NodeId::from_validated(id.to_owned())
}

async fn open(path: &std::path::Path) -> Arc<NodeDbLite<PagedbStorageDefault>> {
    let config = LiteConfig {
        auto_flush_ms: 0,
        sync_enabled: false,
        ..LiteConfig::default()
    };
    NodeDbLite::open_at_path_with_config(path, Encryption::Plaintext, config)
        .await
        .unwrap()
}

/// The destinations of the live edges of `g` that leave `from`.
async fn out_neighbors(db: &NodeDbLite<PagedbStorageDefault>, from: &str) -> Vec<String> {
    let from = node(from);
    let mut neighbors: Vec<String> = db
        .graph_traverse("g", &from, 1, Direction::Out, None)
        .await
        .unwrap()
        .edges
        .iter()
        .filter(|edge| edge.from == from)
        .map(|edge| edge.to.as_str().to_owned())
        .collect();
    neighbors.sort();
    neighbors
}

fn labels_of(db: &NodeDbLite<PagedbStorageDefault>, name: &str) -> Vec<String> {
    let map = db.csr.lock_or_recover();
    let Some(csr) = map.get("g") else {
        return Vec::new();
    };
    let Some(id) = csr.node_id_raw(name) else {
        return Vec::new();
    };
    csr.node_labels(id).into_iter().map(str::to_owned).collect()
}

/// A CSR refusal after a durable edge commit fences the database. The live
/// CSR lacks the committed edge, and no flush stores it. The reopen
/// rebuilds the CSR from the edge rows, so the edge is back.
#[tokio::test]
async fn a_fenced_database_rebuilds_its_csr_on_reopen() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("fenced.db");
    {
        let db = open(&path).await;
        db.graph_insert_edge("g", &node("a"), &node("b"), "E", None)
            .await
            .unwrap();
        db.flush().await.unwrap();
        db.graph_insert_edge("g", &node("a"), &node("c"), "E", None)
            .await
            .unwrap();
        // The post-commit apply refused the committed edge.
        db.csr
            .lock_or_recover()
            .get_mut("g")
            .unwrap()
            .remove_edge("a", "E", "c");
        db.fts_state
            .commits
            .fence("the graph index refused a committed edge write".into());
        assert!(
            db.graph_traverse("g", &node("a"), 1, Direction::Out, None)
                .await
                .is_err(),
            "a fenced database refuses reads"
        );
        assert!(
            db.flush().await.is_err(),
            "a fenced database does not flush"
        );
        db.shutdown().await;
    }

    let db = open(&path).await;
    assert_eq!(
        out_neighbors(&db, "a").await,
        vec!["b".to_string(), "c".to_string()]
    );
}

/// Node labels live only in the CSR, and each flush stores them. A rebuild
/// after an unflushed edge commit keeps the labels of the last flush.
#[tokio::test]
async fn a_rebuild_keeps_the_node_labels_of_the_last_flush() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("labels.db");
    {
        let db = open(&path).await;
        db.graph_insert_edge("g", &node("a"), &node("b"), "E", None)
            .await
            .unwrap();
        crate::nodedb::graph_edges::write_node_labels(
            db.edge_unit_handles(),
            StagedLabels {
                collection: "g".into(),
                node: "a".into(),
                labels: vec!["Person".into()],
                set: true,
            },
        )
        .await
        .unwrap();
        db.flush().await.unwrap();
        db.graph_insert_edge("g", &node("b"), &node("c"), "E", None)
            .await
            .unwrap();
        db.shutdown().await;
    }

    let db = open(&path).await;
    assert_eq!(out_neighbors(&db, "a").await, vec!["b".to_string()]);
    assert_eq!(out_neighbors(&db, "b").await, vec!["c".to_string()]);
    assert_eq!(labels_of(&db, "a"), vec!["Person".to_string()]);
}
