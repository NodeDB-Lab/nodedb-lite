// SPDX-License-Identifier: Apache-2.0

//! A reopen rebuilds the CSR when its stored checkpoints are behind the
//! committed edge rows. Every reopen installs the node labels from their
//! source rows.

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
        let mut notes = crate::storage::publish_notes::PublishNotes::new();
        let memory = db.memory_for(nodedb_mem::EngineId::Graph);
        crate::engine::graph::published::with_csr_write(
            &db.csr,
            &db.csr_published,
            &mut notes,
            Some(&["g"]),
            |map, deferred| {
                let (csr, replaced) = crate::engine::graph::published::cow_csr_mut_replaced(
                    map.get_mut("g").unwrap(),
                    &memory,
                )
                .unwrap();
                csr.remove_edge("a", "E", "c");
                if let Some(old) = replaced {
                    deferred.push(old);
                }
            },
        );
        notes.handle();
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

/// Commit the node label change `set` of `labels` on `name` in `g`.
async fn write_labels(
    db: &NodeDbLite<PagedbStorageDefault>,
    name: &str,
    labels: &[&str],
    set: bool,
) {
    crate::nodedb::graph_edges::write_node_labels(
        db.edge_unit_handles(),
        StagedLabels {
            collection: "g".into(),
            node: name.into(),
            labels: labels.iter().map(|label| (*label).to_owned()).collect(),
            set,
        },
    )
    .await
    .unwrap();
}

/// Labels written after the last flush survive a reopen that rebuilds the
/// CSR from the edge rows. A label batch leaves the checkpoints untrusted.
#[tokio::test]
async fn labels_after_the_last_flush_survive_a_rebuild() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("labels.db");
    {
        let db = open(&path).await;
        db.graph_insert_edge("g", &node("a"), &node("b"), "E", None)
            .await
            .unwrap();
        write_labels(&db, "a", &["Person", "Admin"], true).await;
        db.flush().await.unwrap();
        write_labels(&db, "a", &["Admin"], false).await;
        write_labels(&db, "b", &["Tag"], true).await;
        write_labels(&db, "lonely", &["Tag"], true).await;
        assert!(
            !crate::engine::graph::checkpoint::is_complete(db.storage.as_ref())
                .await
                .unwrap(),
            "a label batch marks the checkpoints incomplete"
        );
        db.graph_insert_edge("g", &node("b"), &node("c"), "E", None)
            .await
            .unwrap();
        db.shutdown().await;
    }

    let db = open(&path).await;
    assert_eq!(out_neighbors(&db, "a").await, vec!["b".to_string()]);
    assert_eq!(out_neighbors(&db, "b").await, vec!["c".to_string()]);
    assert_eq!(labels_of(&db, "a"), vec!["Person".to_string()]);
    assert_eq!(labels_of(&db, "b"), vec!["Tag".to_string()]);
    assert_eq!(labels_of(&db, "lonely"), vec!["Tag".to_string()]);
}

/// Labels written after the last flush survive a reopen that restores the
/// trusted checkpoints. The checkpoints hold no labels, so they come from
/// the source rows.
#[tokio::test]
async fn labels_after_the_last_flush_survive_a_restore() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("restore.db");
    {
        let db = open(&path).await;
        db.graph_insert_edge("g", &node("a"), &node("b"), "E", None)
            .await
            .unwrap();
        db.flush().await.unwrap();
        write_labels(&db, "a", &["Person"], true).await;
        // An edge the checkpoints lack shows whether the reopen rebuilt.
        db.graph_insert_edge("g", &node("a"), &node("c"), "E", None)
            .await
            .unwrap();
        crate::engine::graph::checkpoint::persist_complete(db.storage.as_ref())
            .await
            .unwrap();
        db.shutdown().await;
    }

    let db = open(&path).await;
    assert_eq!(
        out_neighbors(&db, "a").await,
        vec!["b".to_string()],
        "the reopen restored the checkpoints and did not rebuild"
    );
    assert_eq!(labels_of(&db, "a"), vec!["Person".to_string()]);
}

/// Dropping the local state of a graph collection removes its label source
/// rows, so no label comes back on reopen.
#[tokio::test]
async fn a_drop_removes_the_label_rows() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("drop.db");
    {
        let db = open(&path).await;
        db.graph_insert_edge("g", &node("a"), &node("b"), "E", None)
            .await
            .unwrap();
        write_labels(&db, "a", &["Person"], true).await;
        db.graph_insert_edge("other", &node("x"), &node("y"), "E", None)
            .await
            .unwrap();
        crate::nodedb::graph_edges::write_node_labels(
            db.edge_unit_handles(),
            StagedLabels {
                collection: "other".into(),
                node: "x".into(),
                labels: vec!["Kept".into()],
                set: true,
            },
        )
        .await
        .unwrap();
        db.drop_collection_local_state("g").await.unwrap();
        assert!(labels_of(&db, "a").is_empty());
        db.shutdown().await;
    }

    let db = open(&path).await;
    assert!(labels_of(&db, "a").is_empty());
    let stored = crate::engine::graph::node_labels::read_all(db.storage.as_ref())
        .await
        .unwrap();
    assert_eq!(stored.len(), 1, "only the other collection keeps a row");
    let map = db.csr.lock_or_recover();
    let csr = map.get("other").unwrap();
    let id = csr.node_id_raw("x").unwrap();
    assert_eq!(csr.node_labels(id), vec!["Kept"]);
}
