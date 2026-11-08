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
        properties: None,
        valid_from_ms: None,
        valid_until_ms: None,
    }];
    let second = [EdgeInsert {
        from: &a,
        to: &c,
        label: "E",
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
