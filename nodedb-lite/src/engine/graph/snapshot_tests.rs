// SPDX-License-Identifier: Apache-2.0

//! Snapshot CoW isolation and structural-epoch invalidation tests for CSR graph indices.

use std::sync::Arc;

use nodedb_client::NodeDbGraph;
use nodedb_graph::{AlgoParams, Direction, GraphAlgorithm};
use nodedb_types::error::{ErrorCode, NodeDbError};
use nodedb_types::id::NodeId;

use super::index::CsrIndex;
use super::published::{cow_csr_mut, csr_view_for_collection};
use crate::error::LiteError;
use crate::nodedb::LockExt;
use crate::nodedb::graph_edges::write_node_labels;
use crate::query::graph_ops::{algorithms, test_memory, traversal};
use crate::query::txn::graph::StagedLabels;
use crate::storage::engine::StorageEngine;
use crate::storage::pinned_read::SharedPin;
use crate::storage::snapshot_scope::with_snapshot_scope;
use crate::{LiteConfig, NodeDbLite, PagedbStorageMem};

fn node(id: &str) -> NodeId {
    NodeId::from_validated(id.to_owned())
}

async fn open_db() -> Arc<NodeDbLite<PagedbStorageMem>> {
    let storage = PagedbStorageMem::open_in_memory().await.expect("storage");
    NodeDbLite::open_with_config(
        storage,
        LiteConfig {
            auto_flush_ms: 0,
            sync_enabled: false,
            ..LiteConfig::default()
        },
    )
    .await
    .expect("open db")
}

async fn set_label(db: &NodeDbLite<PagedbStorageMem>, collection: &str, name: &str, label: &str) {
    write_node_labels(
        db.edge_unit_handles(),
        StagedLabels {
            collection: collection.to_owned(),
            node: name.to_owned(),
            labels: vec![label.to_owned()],
            set: true,
        },
    )
    .await
    .expect("write node label");
}

#[test]
fn cow_csr_mut_reuses_unique_arc_and_forks_shared_arc_with_labels() {
    let mem = test_memory();
    let mut base = CsrIndex::new(mem.clone());
    base.add_edge("a", "KNOWS", "b").unwrap();
    base.add_node_label("a", "Person").unwrap();

    let mut slot = Arc::new(base);
    let ptr_before = Arc::as_ptr(&slot);

    // Unshared (`strong_count == 1`): in-place zero-copy mutation.
    {
        let csr = cow_csr_mut(&mut slot, &mem).unwrap();
        assert_eq!(std::ptr::from_ref(csr), ptr_before);
        csr.add_edge("b", "KNOWS", "c").unwrap();
    }
    assert_eq!(Arc::as_ptr(&slot), ptr_before);

    // Shared (`strong_count > 1`): fork preserves edges and node labels without
    // mutating the pinned `Arc<CsrIndex>`.
    let pinned = Arc::clone(&slot);
    {
        let csr = cow_csr_mut(&mut slot, &mem).unwrap();
        assert_ne!(std::ptr::from_ref(csr), Arc::as_ptr(&pinned));
        csr.add_edge("c", "LIKES", "d").unwrap();
        csr.add_node_label("d", "Admin").unwrap();
    }

    assert!(pinned.contains_node("a"));
    assert!(pinned.contains_node("b"));
    assert!(pinned.contains_node("c"));
    assert!(!pinned.contains_node("d"));
    let pin_a = pinned.node_id_raw("a").unwrap();
    assert_eq!(pinned.node_labels(pin_a), vec!["Person"]);

    assert!(slot.contains_node("d"));
    let live_a = slot.node_id_raw("a").unwrap();
    let live_d = slot.node_id_raw("d").unwrap();
    assert_eq!(slot.node_labels(live_a), vec!["Person"]);
    assert_eq!(slot.node_labels(live_d), vec!["Admin"]);
}

#[tokio::test]
#[allow(clippy::await_holding_lock)]
async fn pinned_csr_snapshot_isolates_concurrent_writes_without_locking_csr_map() {
    let db = open_db().await;
    db.graph_insert_edge("g", &node("a"), &node("b"), "KNOWS", None)
        .await
        .expect("insert a->b");
    let to_delete = db
        .graph_insert_edge("g", &node("x"), &node("y"), "TEMP", None)
        .await
        .expect("insert x->y");
    set_label(&db, "g", "a", "Person").await;

    let pin = SharedPin::new(
        db.storage
            .begin_snapshot_read(&db.fts_state.commits.snapshots)
            .await
            .expect("begin snapshot"),
    );

    // Mutate after pin: insert edge, delete pre-pin edge, add node label.
    db.graph_insert_edge("g", &node("b"), &node("c"), "KNOWS", None)
        .await
        .expect("insert b->c");
    db.graph_delete_edge("g", &to_delete)
        .await
        .expect("delete x->y");
    set_label(&db, "g", "b", "Admin").await;

    // Hold `db.csr` lock to prove pinned readers never contend on live CSR writes.
    let _writer_lock = db.csr.lock_or_recover();
    with_snapshot_scope(SharedPin::clone(&pin), async {
        let csr = csr_view_for_collection(&db.csr, "g")
            .expect("scoped csr view")
            .expect("g present in pin");
        assert!(csr.contains_node("a"));
        assert!(csr.contains_node("b"));
        assert!(csr.contains_node("x"));
        assert!(!csr.contains_node("c"));

        let a_raw = csr.node_id_raw("a").expect("a");
        let b_raw = csr.node_id_raw("b").expect("b");
        assert_eq!(csr.node_labels(a_raw), vec!["Person"]);
        assert!(csr.node_labels(b_raw).is_empty());

        let nbrs = traversal::neighbors(&db.csr, "g", "b", &[], Direction::Out).expect("neighbors");
        assert!(nbrs.rows.is_empty());

        let x_nbrs =
            traversal::neighbors(&db.csr, "g", "x", &[], Direction::Out).expect("x neighbors");
        assert_eq!(x_nbrs.rows.len(), 1);

        let pr = algorithms::run_algo(
            &db.csr,
            GraphAlgorithm::PageRank,
            &AlgoParams {
                collection: "g".into(),
                ..Default::default()
            },
        )
        .expect("pagerank");
        assert_eq!(pr.rows.len(), 4);

        let sub = db
            .graph_traverse("g", &node("a"), 2, Direction::Out, None)
            .await
            .expect("graph_traverse");
        assert_eq!(sub.edges.len(), 1);
    })
    .await;
    drop(_writer_lock);

    // Unpinned reads see all post-pin mutations.
    let live = csr_view_for_collection(&db.csr, "g")
        .expect("live view")
        .expect("g");
    assert!(live.contains_node("c"));
    let b_raw = live.node_id_raw("b").expect("b");
    assert_eq!(live.node_labels(b_raw), vec!["Admin"]);
    assert!(
        traversal::neighbors(&db.csr, "g", "x", &[], Direction::Out)
            .expect("live x neighbors")
            .rows
            .is_empty()
    );
}

#[tokio::test]
async fn compact_and_rebuild_invalidate_open_csr_pins() {
    let db = open_db().await;
    db.graph_insert_edge("g", &node("a"), &node("b"), "KNOWS", None)
        .await
        .expect("insert a->b");

    let pin_compact = SharedPin::new(
        db.storage
            .begin_snapshot_read(&db.fts_state.commits.snapshots)
            .await
            .expect("begin compact pin"),
    );
    let captured = Arc::clone(
        pin_compact
            .csr()
            .expect("pin csr")
            .get("g")
            .expect("g in pin"),
    );
    db.compact_graph().expect("compact");
    assert_eq!(captured.edge_count(), 1);

    let err = with_snapshot_scope(SharedPin::clone(&pin_compact), async {
        csr_view_for_collection(&db.csr, "g")
            .err()
            .expect("compact must invalidate pin")
    })
    .await;
    assert!(matches!(
        &err,
        LiteError::SnapshotInvalidated { collection } if collection == "g"
    ));
    assert_eq!(NodeDbError::from(err).code(), ErrorCode::WRITE_CONFLICT);
    drop(pin_compact);

    let pin_rebuild = SharedPin::new(
        db.storage
            .begin_snapshot_read(&db.fts_state.commits.snapshots)
            .await
            .expect("begin rebuild pin"),
    );
    db.rebuild_graph_indices().await.expect("rebuild");
    let err = with_snapshot_scope(SharedPin::clone(&pin_rebuild), async {
        csr_view_for_collection(&db.csr, "g")
            .err()
            .expect("rebuild must invalidate pin")
    })
    .await;
    assert!(matches!(
        err,
        LiteError::SnapshotInvalidated { ref collection } if collection == "g"
    ));
}

#[cfg(not(target_arch = "wasm32"))]
#[tokio::test]
async fn purge_drops_csr_and_invalidates_open_pin() {
    let db = open_db().await;
    db.graph_insert_edge("g", &node("a"), &node("b"), "KNOWS", None)
        .await
        .expect("insert a->b");

    let pin = SharedPin::new(
        db.storage
            .begin_snapshot_read(&db.fts_state.commits.snapshots)
            .await
            .expect("begin pin"),
    );
    db.query_engine
        .purge_collection_local("g")
        .await
        .expect("purge g");

    let err = with_snapshot_scope(SharedPin::clone(&pin), async {
        csr_view_for_collection(&db.csr, "g")
            .err()
            .expect("purge must invalidate pin")
    })
    .await;
    assert!(matches!(
        &err,
        LiteError::SnapshotInvalidated { collection } if collection == "g"
    ));
    assert!(
        csr_view_for_collection(&db.csr, "g")
            .expect("live view")
            .is_none()
    );
}
