// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::storage::vector_segment_ext::VectorSegmentExt;
use crate::{Encryption, LiteConfig, NodeDbLite, PagedbStorageDefault};
use nodedb_client::NodeDb;
use nodedb_types::Namespace;

async fn open(path: &std::path::Path) -> Arc<NodeDbLite<PagedbStorageDefault>> {
    let storage = PagedbStorageDefault::open(path, Encryption::Plaintext)
        .await
        .unwrap();
    NodeDbLite::open_with_config(
        storage,
        LiteConfig {
            auto_flush_ms: 0,
            auto_compact_ms: 0,
            ..LiteConfig::default()
        },
    )
    .await
    .unwrap()
}

async fn head_segment(db: &NodeDbLite<PagedbStorageDefault>, key: &VectorIndexKey) -> String {
    let raw = key.checkpoint_key().unwrap();
    let envelope = db
        .storage
        .get(Namespace::Vector, &raw)
        .await
        .unwrap()
        .unwrap();
    let graph = crate::engine::vector::checkpoint::decode_checkpoint(&raw, &envelope).unwrap();
    crate::engine::vector::checkpoint::backing_name(key, &graph.stamp).unwrap()
}

/// A drop deletes every segment of the index, and a recreated index under the same key leaks none of them.
#[tokio::test]
async fn a_dropped_index_leaves_no_segment_after_a_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("drop.pagedb");
    let key = VectorIndexKey::new("vectors", "");
    let db = open(&path).await;
    db.vector_insert("vectors", "a", &[1.0, 0.0], None)
        .await
        .unwrap();
    db.flush().await.unwrap();
    let first = head_segment(&db, &key).await;
    db.vector_insert("vectors", "b", &[0.0, 1.0], None)
        .await
        .unwrap();
    db.flush().await.unwrap();
    let second = head_segment(&db, &key).await;
    assert_ne!(first, second);
    assert!(
        db.storage
            .open_vector_segment(&second)
            .await
            .unwrap()
            .is_some()
    );
    // A segment write whose head never commits leaves a ledger name the drop must cover.
    let orphan = format!("{second}x");
    let intent = crate::engine::vector::segment_retire::write(
        db.storage.as_ref(),
        db.storage.as_ref(),
        &key,
        &orphan,
        Some((2, vec![vec![1.0, 1.0]], vec![7])),
    )
    .await
    .unwrap();
    assert!(intent.is_some());
    assert!(
        db.storage
            .open_vector_segment(&orphan)
            .await
            .unwrap()
            .is_some()
    );

    vector_drop_index(&db.query_engine, None, key.clone())
        .unwrap()
        .await
        .unwrap();
    db.shutdown().await;
    drop(db);

    let db = open(&path).await;
    for name in [&first, &second, &orphan] {
        assert!(
            db.storage
                .open_vector_segment(name)
                .await
                .unwrap()
                .is_none(),
            "segment {name} of the dropped index remains"
        );
    }
    for raw in [key.segment_ledger_key().unwrap(), b"vseg_dropped".to_vec()] {
        assert!(
            db.storage
                .get(Namespace::Vector, &raw)
                .await
                .unwrap()
                .is_none()
        );
    }

    db.vector_insert("vectors", "c", &[1.0, 0.5], None)
        .await
        .unwrap();
    db.flush().await.unwrap();
    let recreated = head_segment(&db, &key).await;
    assert!(
        db.storage
            .open_vector_segment(&recreated)
            .await
            .unwrap()
            .is_some()
    );
    for name in [&first, &second, &orphan] {
        assert!(
            db.storage
                .open_vector_segment(name)
                .await
                .unwrap()
                .is_none()
        );
    }
    let hits = db
        .vector_search("vectors", &[1.0, 0.5], 5, None, None)
        .await
        .unwrap();
    assert_eq!(
        hits.iter().map(|hit| hit.id.as_str()).collect::<Vec<_>>(),
        ["c"]
    );
    db.shutdown().await;
}
