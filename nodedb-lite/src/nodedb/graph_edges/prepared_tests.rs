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

pub(super) fn node(id: &str) -> NodeId {
    NodeId::from_validated(id.to_owned())
}

pub(super) async fn database() -> Arc<NodeDbLite<HistoryFaultStorage>> {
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
pub(super) async fn live_out_edges(db: &Arc<NodeDbLite<HistoryFaultStorage>>, from: &str) -> usize {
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
pub(super) fn live_node(db: &NodeDbLite<HistoryFaultStorage>, name: &str) -> bool {
    db.csr
        .lock_or_recover()
        .get("g")
        .is_some_and(|csr| csr.contains_node(name))
}

pub(super) async fn wait_for_history(db: &NodeDbLite<HistoryFaultStorage>) {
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
async fn csr_incremental_memory_matches_estimated_memory_bytes_across_mutations() {
    use nodedb_types::Value;
    use nodedb_types::document::Document;

    use crate::PagedbStorageMem;
    use crate::engine::graph::tracker::{tracked_put_edge, tracked_remove_edge};
    use crate::query::txn::graph::StagedLabels;

    let storage = PagedbStorageMem::open_in_memory().await.unwrap();
    let db = NodeDbLite::open(storage).await.unwrap();

    let assert_coherent = |db: &NodeDbLite<PagedbStorageMem>| -> usize {
        let map = db.csr.lock_or_recover();
        let tracker = db.csr_state.lock_or_recover();
        let sum: usize = map
            .keys()
            .map(|coll| tracker.collection_mem_bytes(coll))
            .sum();
        assert_eq!(tracker.total_mem_bytes(), sum);
        for (coll, csr) in map.iter() {
            let tracked = tracker.collection_mem_bytes(coll);
            let est = csr.estimated_memory_bytes();
            assert!(tracked > 0 && est > 0);
            assert!(
                tracked <= est.saturating_mul(2).saturating_add(1024)
                    && est <= tracked.saturating_mul(16).saturating_add(4096),
                "tracked={tracked} diverged from estimated={est} for {coll}"
            );
        }
        tracker.total_mem_bytes()
    };

    // Unweighted simple edge
    let e1 = db
        .graph_insert_edge("g", &node("n1"), &node("n2"), "KNOWS", None)
        .await
        .unwrap();
    let m1 = assert_coherent(&db);
    assert!(m1 > 0);

    // Weighted edge (flips has_weights)
    let mut props = Document::new("");
    props.set("weight", Value::Float(2.5));
    let _e2 = db
        .graph_insert_edge("g", &node("n2"), &node("n3"), "LIKES", Some(props))
        .await
        .unwrap();
    let m2 = assert_coherent(&db);
    assert!(m2 > m1);

    // Parallel edge id (flips has_edge_ids)
    let _ids = db
        .insert_edge_unit(
            "TEST",
            "g",
            &[EdgeInsert {
                from: &node("n1"),
                to: &node("n2"),
                label: "KNOWS",
                edge_id: "p1",
                properties: None,
                valid_from_ms: None,
                valid_until_ms: None,
            }],
        )
        .await
        .unwrap();
    let m3 = assert_coherent(&db);
    assert!(m3 > m2);

    // Node label on new node increases byte estimate
    super::write_node_labels(
        db.edge_unit_handles(),
        StagedLabels {
            collection: "g".into(),
            node: "n4".into(),
            labels: vec!["Person".into()],
            set: true,
        },
    )
    .await
    .unwrap();
    let m4 = assert_coherent(&db);
    assert!(m4 > m3);

    // Delete buffered edge decreases byte estimate
    db.graph_delete_edge("g", &e1).await.unwrap();
    let m5 = assert_coherent(&db);
    assert!(m5 < m4);

    // Compact syncs baseline exactly to CsrIndex::estimated_memory_bytes()
    db.compact_graph().unwrap();
    let compacted_est = db.csr.lock_or_recover()["g"].estimated_memory_bytes();
    assert_eq!(
        db.csr_state.lock_or_recover().total_mem_bytes(),
        compacted_est
    );

    // Direct tracked_put_edge / tracked_remove_edge round-trip & drop cleanup
    let mut csr =
        crate::engine::graph::index::CsrIndex::new(crate::query::graph_ops::test_memory());
    let mut mem = csr.estimated_memory_bytes();
    tracked_put_edge(&mut csr, &mut mem, "a", "L", "b", "", 1.0).unwrap();
    let after_first = mem;
    tracked_put_edge(&mut csr, &mut mem, "a", "L", "c", "", 1.0).unwrap();
    assert!(mem > after_first);
    tracked_remove_edge(&mut csr, &mut mem, "a", "L", "c", "");
    assert!(mem < after_first + 80);

    db.query_engine.purge_collection_local("g").await.unwrap();
    assert_eq!(db.csr_state.lock_or_recover().total_mem_bytes(), 0);
}
