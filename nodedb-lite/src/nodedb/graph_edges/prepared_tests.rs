// SPDX-License-Identifier: Apache-2.0

//! Graph source publication preserves native state through discard and cancellation.

use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use loro::{Container, ContainerTrait, LoroDoc, ValueOrContainer};
use nodedb_client::NodeDbGraph;
use nodedb_crdt::CrdtState;
use nodedb_types::graph::Direction;
use nodedb_types::id::NodeId;

use crate::NodeDbLite;
use crate::engine::graph::edge::edge_crdt_collection;
use crate::engine::graph::history;
use crate::nodedb::LockExt;

use super::history_fault::HistoryFaultStorage;
use super::{EdgeInsert, insert_edges};

fn node(id: &str) -> NodeId {
    NodeId::from_validated(id.to_owned())
}

async fn database() -> Arc<NodeDbLite<HistoryFaultStorage>> {
    let storage = HistoryFaultStorage::open().await;
    history::set_bitemporal(&storage, "g", true).await.unwrap();
    NodeDbLite::open(storage).await.unwrap()
}

fn identity(snapshot: &[u8], collection: &str, id: &str) -> loro::ContainerID {
    let doc = LoroDoc::new();
    doc.import(snapshot).unwrap();
    let Some(ValueOrContainer::Container(Container::Map(row))) = doc.get_map(collection).get(id)
    else {
        panic!("edge row excludes its native map");
    };
    row.id()
}

#[tokio::test]
async fn discarded_delete_preserves_native_parent_and_delayed_peer_edits() {
    let db = database().await;
    let edge = db
        .graph_insert_edge("g", &node("a"), &node("b"), "E", None)
        .await
        .unwrap();
    let collection = edge_crdt_collection("g");
    let key = edge.to_string();
    let (before, parent, pending, snapshot) = {
        let crdt = db.crdt.lock_or_recover();
        let snapshot = crdt.export_snapshot(&collection).unwrap();
        (
            crdt.read_document(&collection, &key),
            identity(&snapshot, &collection, &key),
            crdt.pending_count(),
            snapshot,
        )
    };
    let peer = CrdtState::new(91).unwrap();
    peer.import_local(&snapshot).unwrap();
    let frontier = peer.oplog_version_vector();
    peer.set_fields(&collection, &key, &[("delayed", "remote".into())])
        .unwrap();
    let delayed = peer.export_updates_since(&frontier).unwrap();

    db.storage.fail_next_history.store(true, Ordering::SeqCst);
    assert!(db.graph_delete_edge("g", &edge).await.is_err());
    {
        let mut crdt = db.crdt.lock_or_recover();
        let snapshot = crdt.export_snapshot(&collection).unwrap();
        assert_eq!(identity(&snapshot, &collection, &key), parent);
        assert_eq!(crdt.read_document(&collection, &key), before);
        assert_eq!(crdt.pending_count(), pending);
        crdt.import_remote(&collection, &delayed).unwrap();
        assert_eq!(
            crdt.read_document(&collection, &key),
            peer.read_row_deep(&collection, &key)
        );
        assert_eq!(
            identity(
                &crdt.export_snapshot(&collection).unwrap(),
                &collection,
                &key
            ),
            parent
        );
    }
    assert_eq!(
        db.graph_traverse("g", &node("a"), 1, Direction::Out, None)
            .await
            .unwrap()
            .edges
            .len(),
        1
    );
    assert_eq!(
        history::collection_rows(db.storage.as_ref(), "g")
            .await
            .unwrap()
            .len(),
        1
    );
}

#[tokio::test]
async fn cancelled_caller_retains_owned_csr_source_and_history_publication() {
    let db = database().await;
    db.storage.pause_next_history.store(true, Ordering::SeqCst);
    let writer = db.clone();
    let task = tokio::spawn(async move {
        writer
            .graph_insert_edge("g", &node("a"), &node("b"), "E", None)
            .await
    });
    tokio::time::timeout(
        Duration::from_secs(5),
        db.storage.history_entered.notified(),
    )
    .await
    .unwrap();
    task.abort();
    let _ = task.await;
    assert!(db.query_engine.edge_write_gates.try_lock("g").is_err());
    db.storage.history_release.notify_one();
    let permit = tokio::time::timeout(Duration::from_secs(5), db.fts_state.admit_exclusive())
        .await
        .unwrap()
        .unwrap();
    drop(permit);
    assert_eq!(
        db.graph_traverse("g", &node("a"), 1, Direction::Out, None)
            .await
            .unwrap()
            .edges
            .len(),
        1
    );
    let collection = edge_crdt_collection("g");
    assert_eq!(db.crdt.lock_or_recover().list_ids(&collection).len(), 1);
    assert_eq!(
        history::collection_rows(db.storage.as_ref(), "g")
            .await
            .unwrap()
            .len(),
        1
    );
}

#[tokio::test]
async fn cancelled_delete_with_definite_abort_restores_csr_and_preserves_native_parent() {
    let db = database().await;
    let edge = db
        .graph_insert_edge("g", &node("a"), &node("b"), "E", None)
        .await
        .unwrap();
    let collection = edge_crdt_collection("g");
    let key = edge.to_string();
    let parent = identity(
        &db.crdt
            .lock_or_recover()
            .export_snapshot(&collection)
            .unwrap(),
        &collection,
        &key,
    );
    db.storage.pause_next_history.store(true, Ordering::SeqCst);
    db.storage.fail_next_history.store(true, Ordering::SeqCst);
    let writer = db.clone();
    let task = tokio::spawn(async move { writer.graph_delete_edge("g", &edge).await });
    tokio::time::timeout(
        Duration::from_secs(5),
        db.storage.history_entered.notified(),
    )
    .await
    .unwrap();
    task.abort();
    let _ = task.await;
    db.storage.history_release.notify_one();
    let permit = tokio::time::timeout(Duration::from_secs(5), db.fts_state.admit_exclusive())
        .await
        .unwrap()
        .unwrap();
    drop(permit);
    assert_eq!(
        db.graph_traverse("g", &node("a"), 1, Direction::Out, None)
            .await
            .unwrap()
            .edges
            .len(),
        1
    );
    assert_eq!(
        identity(
            &db.crdt
                .lock_or_recover()
                .export_snapshot(&collection)
                .unwrap(),
            &collection,
            &key
        ),
        parent
    );
    assert_eq!(
        history::collection_rows(db.storage.as_ref(), "g")
            .await
            .unwrap()
            .len(),
        1
    );
}

#[tokio::test]
async fn repeated_collection_groups_share_one_native_candidate() {
    let db = database().await;
    let (a, b, c) = (node("a"), node("b"), node("c"));
    let first = [EdgeInsert {
        from: &a,
        to: &b,
        label: "E",
        edge_id: "",
        properties: None,
        valid_from_ms: None,
        valid_until_ms: None,
    }];
    let second = [EdgeInsert {
        from: &a,
        to: &c,
        label: "E",
        edge_id: "",
        properties: None,
        valid_from_ms: None,
        valid_until_ms: None,
    }];
    let ids = insert_edges(
        db.edge_unit_handles(),
        "GRAPH INSERT EDGE",
        &[("g", &first), ("g", &second)],
    )
    .await
    .unwrap();
    let collection = edge_crdt_collection("g");
    let crdt = db.crdt.lock_or_recover();
    for id in &ids {
        assert!(crdt.exists(&collection, &id.to_string()));
    }
    let peer = CrdtState::new(92).unwrap();
    for delta in crdt.pending_deltas() {
        if delta.collection == collection {
            peer.import(&delta.delta_bytes).unwrap();
        }
    }
    for id in ids {
        assert_eq!(
            peer.read_row_deep(&collection, &id.to_string()),
            crdt.read_document(&collection, &id.to_string())
        );
    }
}

/// The edges that leave `from` in the live CSR, read on another task.
async fn live_out_edges(db: &Arc<NodeDbLite<HistoryFaultStorage>>, from: &str) -> usize {
    let reader = Arc::clone(db);
    let from = node(from);
    tokio::spawn(async move {
        reader
            .graph_traverse("g", &from, 1, Direction::Out, None)
            .await
            .unwrap()
            .edges
            .iter()
            .filter(|edge| edge.from == from)
            .count()
    })
    .await
    .unwrap()
}

/// Whether the live CSR of `g` holds node `name`.
fn live_node(db: &NodeDbLite<HistoryFaultStorage>, name: &str) -> bool {
    db.csr
        .lock_or_recover()
        .get("g")
        .is_some_and(|csr| csr.contains_node(name))
}

async fn wait_for_history(db: &NodeDbLite<HistoryFaultStorage>) {
    tokio::time::timeout(
        Duration::from_secs(5),
        db.storage.history_entered.notified(),
    )
    .await
    .unwrap();
}

#[tokio::test]
async fn a_reader_sees_no_edge_change_before_the_unit_commits() {
    let db = database().await;
    db.graph_insert_edge("g", &node("a"), &node("x"), "E", None)
        .await
        .unwrap();

    db.storage.pause_next_history.store(true, Ordering::SeqCst);
    let writer = Arc::clone(&db);
    let insert = tokio::spawn(async move {
        writer
            .graph_insert_edge("g", &node("a"), &node("b"), "E", None)
            .await
    });
    wait_for_history(&db).await;
    assert_eq!(live_out_edges(&db, "a").await, 1, "the insert is pending");
    assert!(!live_node(&db, "b"), "a pending insert interns no node");
    db.storage.history_release.notify_one();
    let inserted = insert.await.unwrap().unwrap();
    assert_eq!(live_out_edges(&db, "a").await, 2);

    db.storage.pause_next_history.store(true, Ordering::SeqCst);
    let writer = Arc::clone(&db);
    let delete = tokio::spawn(async move { writer.graph_delete_edge("g", &inserted).await });
    wait_for_history(&db).await;
    assert_eq!(live_out_edges(&db, "a").await, 2, "the delete is pending");
    db.storage.history_release.notify_one();
    delete.await.unwrap().unwrap();
    assert_eq!(live_out_edges(&db, "a").await, 1);
}

#[tokio::test]
async fn a_failed_unit_leaves_the_live_csr_unchanged() {
    let db = database().await;
    db.graph_insert_edge("g", &node("a"), &node("x"), "E", None)
        .await
        .unwrap();
    db.storage.fail_next_history.store(true, Ordering::SeqCst);
    assert!(
        db.graph_insert_edge("g", &node("a"), &node("b"), "F", None)
            .await
            .is_err()
    );
    assert!(!live_node(&db, "b"), "the failed insert interns no node");
    assert!(
        db.csr
            .lock_or_recover()
            .get("g")
            .is_some_and(|csr| csr.label_id("F").is_none()),
        "the failed insert interns no label"
    );
    assert_eq!(live_out_edges(&db, "a").await, 1);
}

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
