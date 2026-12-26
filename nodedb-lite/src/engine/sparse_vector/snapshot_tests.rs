// SPDX-License-Identifier: Apache-2.0

//! Snapshot cut isolation and flush-horizon tests for sparse vector indexes.

use nodedb_client::NodeDb;
use nodedb_physical::PhysicalTaskVisitor;
use nodedb_physical::physical_plan::VectorOp;
use nodedb_query::scan_filter::{FilterOp, ScanFilter};
use nodedb_types::document::Document;
use nodedb_types::error::ErrorCode;
use nodedb_types::{DatabaseId, QualifiedCollection, SparseVector, SystemTimeScope, Value};

use super::index::{SparseInvertedIndex, UNVERSIONED};
use crate::nodedb::LockExt;
use crate::query::physical_visitor::LiteDataPlaneVisitor;
use crate::storage::engine::StorageEngine;
use crate::storage::pinned_read::SharedPin;
use crate::storage::snapshot_scope::with_snapshot_scope;
use crate::{LiteConfig, NodeDbLite, PagedbStorageMem};

fn sv(entries: &[(u32, f32)]) -> SparseVector {
    SparseVector::from_entries(entries.to_vec()).expect("sparse vector")
}

fn tagged_doc(id: &str, tag: &str) -> Document {
    let mut doc = Document::new(id);
    doc.set("tag", Value::String(tag.to_owned()));
    doc
}

#[test]
fn sparse_index_version_reads_and_purge_honor_cuts_and_horizon() {
    let mut idx = SparseInvertedIndex::new();
    idx.insert_at("d1", &sv(&[(1, 3.0)]), 10);
    idx.insert_at("d2", &sv(&[(1, 2.0)]), 12);
    idx.insert_at("unv", &sv(&[(1, 1.0)]), UNVERSIONED);

    idx.insert_at("d1", &sv(&[(2, 9.0)]), 20);
    assert!(idx.delete_at("d2", 22));
    idx.insert_at("d3", &sv(&[(1, 5.0)]), 25);
    assert_eq!(idx.ended_len(), 2);

    let hits_15 = idx.search_at(&sv(&[(1, 1.0)]), 10, 15);
    assert_eq!(
        hits_15
            .iter()
            .map(|h| (h.doc_id.as_str(), h.score))
            .collect::<Vec<_>>(),
        vec![("d1", 3.0), ("d2", 2.0), ("unv", 1.0)]
    );

    let hits_21 = idx.search_at(&sv(&[(1, 1.0)]), 10, 21);
    assert_eq!(
        hits_21
            .iter()
            .map(|h| (h.doc_id.as_str(), h.score))
            .collect::<Vec<_>>(),
        vec![("d2", 2.0), ("unv", 1.0)]
    );

    // Purging at horizon 20 drops d1's ended version (sys_to=20) and keeps d2's (sys_to=22).
    assert_eq!(idx.purge_versions_below(20), 1);
    assert_eq!(idx.ended_len(), 1);
    assert_eq!(
        idx.search_at(&sv(&[(1, 1.0)]), 10, 21)
            .iter()
            .map(|h| h.doc_id.as_str())
            .collect::<Vec<_>>(),
        vec!["d2", "unv"]
    );

    assert_eq!(idx.purge_versions_below(30), 1);
    assert_eq!(idx.ended_len(), 0);
}

#[tokio::test]
async fn nodedb_sparse_snapshot_isolates_api_and_physical_filtered_reads() {
    let storage = PagedbStorageMem::open_in_memory().await.expect("storage");
    let db = NodeDbLite::open_with_config(
        storage,
        LiteConfig {
            auto_flush_ms: 0,
            sync_enabled: false,
            ..LiteConfig::default()
        },
    )
    .await
    .expect("open");

    db.execute_sql("CREATE COLLECTION sdocs", &[])
        .await
        .expect("create sdocs");
    db.document_put("sdocs", tagged_doc("d1", "keep"))
        .await
        .expect("put d1");
    db.document_put("sdocs", tagged_doc("d2", "keep"))
        .await
        .expect("put d2");
    db.sparse_insert("sdocs", "emb", "d1", &[(1, 10.0), (2, 1.0)])
        .await
        .expect("sparse d1");
    db.sparse_insert("sdocs", "emb", "d2", &[(1, 5.0)])
        .await
        .expect("sparse d2");

    let pin = SharedPin::new(
        db.storage
            .begin_snapshot_read(&db.fts_state.commits.snapshots)
            .await
            .expect("pin"),
    );

    // Post-capture: overwrite d1, delete d2, insert d3, flush.
    db.document_put("sdocs", tagged_doc("d1", "drop"))
        .await
        .expect("update d1 doc");
    db.sparse_insert("sdocs", "emb", "d1", &[(3, 9.0)])
        .await
        .expect("overwrite d1 sparse");
    db.sparse_delete("sdocs", "emb", "d2")
        .await
        .expect("delete d2 sparse");
    db.document_delete("sdocs", "d2")
        .await
        .expect("delete d2 doc");
    db.document_put("sdocs", tagged_doc("d3", "keep"))
        .await
        .expect("put d3 doc");
    db.sparse_insert("sdocs", "emb", "d3", &[(1, 50.0)])
        .await
        .expect("insert d3 sparse");
    db.flush().await.expect("flush while pinned");

    let keep_filter = zerompk::to_msgpack_vec(&vec![ScanFilter {
        field: "tag".to_owned(),
        op: FilterOp::Eq,
        value: Value::String("keep".into()),
        clauses: Vec::new(),
        expr: None,
    }])
    .expect("encode filter");

    with_snapshot_scope(SharedPin::clone(&pin), async {
        assert_eq!(
            db.sparse_search("sdocs", "emb", &[(1, 1.0)], 10)
                .await
                .expect("pinned sparse search"),
            vec![("d1".into(), 10.0), ("d2".into(), 5.0)]
        );
        assert!(
            db.sparse_search("sdocs", "emb", &[(3, 1.0)], 10)
                .await
                .expect("post-capture term hidden")
                .is_empty()
        );

        let filtered = LiteDataPlaneVisitor::new(&db.query_engine)
            .vector(&VectorOp::SparseSearch {
                collection: QualifiedCollection::new(DatabaseId::DEFAULT, "sdocs"),
                field_name: "emb".into(),
                query_entries: vec![(1, 1.0)],
                top_k: Some(10),
                filters: keep_filter.clone(),
                rls_filters: Vec::new(),
                system_time: SystemTimeScope::Current,
            })
            .expect("build physical sparse search")
            .await
            .expect("run physical sparse search");
        assert_eq!(
            filtered.rows,
            vec![
                vec![Value::String("d1".into()), Value::Float(10.0)],
                vec![Value::String("d2".into()), Value::Float(5.0)],
            ]
        );
    })
    .await;

    assert_eq!(
        db.sparse_search("sdocs", "emb", &[(1, 1.0)], 10)
            .await
            .expect("latest sparse search"),
        vec![("d3".into(), 50.0)]
    );
    assert_eq!(
        db.sparse_state
            .manager
            .lock_or_recover()
            .ended_len("sdocs", "emb"),
        2
    );

    db.fts_state.commits.snapshots.bump_structural("sdocs");
    with_snapshot_scope(pin, async {
        let err = db
            .sparse_search("sdocs", "emb", &[(1, 1.0)], 10)
            .await
            .expect_err("invalidated sparse search");
        assert_eq!(err.code(), ErrorCode::WRITE_CONFLICT);
    })
    .await;

    db.shutdown().await;
}
