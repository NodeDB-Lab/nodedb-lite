// SPDX-License-Identifier: Apache-2.0

use nodedb_client::NodeDb;
use nodedb_lite::{LiteConfig, NodeDbLite, PagedbStorageMem};

fn config() -> LiteConfig {
    LiteConfig {
        auto_flush_ms: 0,
        sync_enabled: false,
        ..LiteConfig::default()
    }
}

#[tokio::test]
async fn named_and_base_vectors_retain_exact_owners_after_eviction_and_reopen() {
    let storage = PagedbStorageMem::open_in_memory().await.unwrap();
    let db = NodeDbLite::open_with_config(storage.clone(), config())
        .await
        .unwrap();
    let owners = [
        ("a", "b"),
        ("a:b", ""),
        ("a/b", "c"),
        ("a", "b/c"),
        ("\0", "文"),
        ("文", "\0"),
        ("", ""),
    ];
    for (position, (collection, field)) in owners.iter().enumerate() {
        db.vector_insert_field(
            collection,
            field,
            &format!("doc{position}"),
            &[position as f32 + 1.0, 1.0],
            None,
        )
        .await
        .unwrap();
    }
    db.vector_delete_field("a", "b", "doc0").await.unwrap();
    db.flush().await.unwrap();
    assert_eq!(
        db.evict_collections(owners.len()).await.unwrap(),
        owners.len()
    );
    for (position, (collection, field)) in owners.iter().enumerate() {
        let hits = db
            .vector_search_field(collection, field, &[position as f32 + 1.0, 1.0], 10, None)
            .await
            .unwrap();
        let expected = if position == 0 {
            Vec::new()
        } else {
            vec![format!("doc{position}")]
        };
        assert_eq!(
            hits.into_iter().map(|hit| hit.id).collect::<Vec<_>>(),
            expected
        );
    }
    db.shutdown().await;
    drop(db);

    let reopened = NodeDbLite::open_with_config(storage, config())
        .await
        .unwrap();
    for (position, (collection, field)) in owners.iter().enumerate() {
        let hits = reopened
            .vector_search_field(collection, field, &[position as f32 + 1.0, 1.0], 10, None)
            .await
            .unwrap();
        let expected = if position == 0 {
            Vec::new()
        } else {
            vec![format!("doc{position}")]
        };
        assert_eq!(
            hits.into_iter().map(|hit| hit.id).collect::<Vec<_>>(),
            expected
        );
    }
    reopened.shutdown().await;
}

#[tokio::test]
async fn loaded_collections_names_exact_collections_without_field_labels() {
    let db =
        NodeDbLite::open_with_config(PagedbStorageMem::open_in_memory().await.unwrap(), config())
            .await
            .unwrap();
    db.vector_insert_field("a", "b", "one", &[1.0, 0.0], None)
        .await
        .unwrap();
    db.vector_insert_field("a", "other", "two", &[0.0, 1.0], None)
        .await
        .unwrap();
    db.vector_insert("a:b", "three", &[1.0, 1.0], None)
        .await
        .unwrap();
    assert_eq!(db.loaded_collections().unwrap(), vec!["a", "a:b"]);
    db.shutdown().await;
}
