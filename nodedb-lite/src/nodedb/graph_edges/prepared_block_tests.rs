// SPDX-License-Identifier: Apache-2.0

//! Block-scoped graph edge and node label publication tests.

use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use nodedb_client::NodeDbGraph;
use nodedb_types::graph::Direction;

use crate::nodedb::LockExt;

use super::prepared_tests::{database, live_node, live_out_edges, node, wait_for_history};

#[tokio::test]
async fn a_block_publishes_its_edges_only_after_its_batch_commits() {
    let db = database().await;
    db.graph_insert_edge("g", &node("a"), &node("x"), "E", None)
        .await
        .unwrap();
    let mut tx = db.begin();
    tx.graph_insert_edge("g", &node("a"), &node("b"), "E", None)
        .await
        .unwrap();
    assert_eq!(
        live_out_edges(&db, "a").await,
        1,
        "a staged edge stays private"
    );

    db.storage.pause_next_history.store(true, Ordering::SeqCst);
    let (committed, ()) = tokio::join!(tx.commit(), async {
        wait_for_history(&db).await;
        assert_eq!(
            live_out_edges(&db, "a").await,
            1,
            "a committing block's edge stays private until its batch commits"
        );
        assert!(!live_node(&db, "b"));
        db.storage.history_release.notify_one();
    });
    committed.unwrap();
    assert_eq!(live_out_edges(&db, "a").await, 2);
}

#[tokio::test]
async fn a_failed_or_rolled_back_block_leaves_the_live_csr_unchanged() {
    let db = database().await;
    db.graph_insert_edge("g", &node("a"), &node("x"), "E", None)
        .await
        .unwrap();

    let mut tx = db.begin();
    tx.graph_insert_edge("g", &node("a"), &node("b"), "E", None)
        .await
        .unwrap();
    db.storage.fail_next_history.store(true, Ordering::SeqCst);
    assert!(tx.commit().await.is_err());
    assert!(!live_node(&db, "b"), "the failed block interns no node");
    assert_eq!(live_out_edges(&db, "a").await, 1);

    let mut tx = db.begin();
    tx.graph_insert_edge("g", &node("a"), &node("c"), "E", None)
        .await
        .unwrap();
    tx.rollback().await.unwrap();
    assert!(
        !live_node(&db, "c"),
        "the rolled back block interns no node"
    );
    assert_eq!(live_out_edges(&db, "a").await, 1);
}

#[tokio::test]
async fn a_block_applies_its_edge_writes_in_statement_order() {
    let db = database().await;
    let seeded = db
        .graph_insert_edge("g", &node("a"), &node("x"), "E", None)
        .await
        .unwrap();
    let mut tx = db.begin();
    tx.graph_delete_edge("g", &seeded).await.unwrap();
    tx.graph_insert_edge("g", &node("a"), &node("x"), "E", None)
        .await
        .unwrap();
    let added = tx
        .graph_insert_edge("g", &node("a"), &node("c"), "E", None)
        .await
        .unwrap();
    tx.graph_delete_edge("g", &added).await.unwrap();
    let own = tx
        .graph_traverse("g", &node("a"), 1, Direction::Out, None)
        .await
        .unwrap();
    assert_eq!(
        own.edges.len(),
        1,
        "the block reads its own writes in order"
    );
    assert_eq!(own.edges[0].to, node("x"));
    tx.commit().await.unwrap();

    let live = db
        .graph_traverse("g", &node("a"), 1, Direction::Out, None)
        .await
        .unwrap();
    assert_eq!(live.edges.len(), 1, "delete then insert keeps the edge");
    assert_eq!(live.edges[0].to, node("x"));
}

/// A node label write that races an edge unit waits until the unit's batch
/// resolves, so it interns no node between the unit's check and its apply.
#[tokio::test]
async fn a_label_write_racing_an_edge_unit_waits_for_its_publication() {
    use crate::query::txn::graph::StagedLabels;

    let db = database().await;
    db.storage.pause_next_history.store(true, Ordering::SeqCst);
    let writer = Arc::clone(&db);
    let insert = tokio::spawn(async move {
        writer
            .graph_insert_edge("g", &node("a"), &node("b"), "E", None)
            .await
    });
    wait_for_history(&db).await;

    let labeler = Arc::clone(&db);
    let mut label = tokio::spawn(async move {
        super::write_node_labels(
            labeler.edge_unit_handles(),
            StagedLabels {
                collection: "g".into(),
                node: "z".into(),
                labels: vec!["Person".into()],
                set: true,
            },
        )
        .await
    });
    assert!(
        tokio::time::timeout(Duration::from_millis(20), &mut label)
            .await
            .is_err(),
        "the label write waits for the pending edge unit"
    );
    assert!(
        !live_node(&db, "z"),
        "a waiting label write interns no node"
    );
    assert!(!live_node(&db, "b"), "a pending insert interns no node");

    db.storage.history_release.notify_one();
    insert.await.unwrap().unwrap();
    label.await.unwrap().unwrap();
    assert!(live_node(&db, "b"));
    assert!(live_node(&db, "z"));
    assert!(
        db.fts_state.commits.check_available().is_ok(),
        "no apply refused, so nothing is fenced"
    );
}

/// A label batch that does not commit changes no live label and interns no
/// node. The write returns the storage error and fences nothing.
#[tokio::test]
async fn a_failed_label_batch_leaves_the_csr_unchanged() {
    use crate::query::txn::graph::StagedLabels;

    let db = database().await;
    db.graph_insert_edge("g", &node("a"), &node("b"), "E", None)
        .await
        .unwrap();
    let write = |node: &str| {
        super::write_node_labels(
            db.edge_unit_handles(),
            StagedLabels {
                collection: "g".into(),
                node: node.into(),
                labels: vec!["Person".into()],
                set: true,
            },
        )
    };
    db.storage.fail_next_graph.store(true, Ordering::SeqCst);
    assert!(write("a").await.is_err());
    db.storage.fail_next_graph.store(true, Ordering::SeqCst);
    assert!(write("z").await.is_err());

    {
        let map = db.csr.lock_or_recover();
        let csr = map.get("g").unwrap();
        assert!(csr.labeled_nodes().is_empty(), "no label applied");
        assert!(!csr.contains_node("z"), "no node interned");
    }
    assert!(
        crate::engine::graph::node_labels::read_all(db.storage.as_ref())
            .await
            .unwrap()
            .is_empty(),
        "no label source row committed"
    );
    assert!(
        db.fts_state.commits.check_available().is_ok(),
        "an absent batch fences nothing"
    );
    write("a").await.unwrap();
    assert!(!db.csr.lock_or_recover()["g"].labeled_nodes().is_empty());
}
