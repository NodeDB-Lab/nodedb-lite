// SPDX-License-Identifier: Apache-2.0

use std::time::Duration;

use nodedb_client::NodeDb;

use crate::{LiteConfig, NodeDbLite, PagedbStorageMem};

#[tokio::test]
async fn vector_source_writes_wait_for_admission() {
    let storage = PagedbStorageMem::open_in_memory().await.unwrap();
    let db = NodeDbLite::open_with_config(
        storage,
        LiteConfig {
            auto_flush_ms: 0,
            sync_enabled: false,
            ..LiteConfig::default()
        },
    )
    .await
    .unwrap();

    macro_rules! admitted {
        ($write:expr, $check:expr) => {{
            let permit = db.fts_state.admit_exclusive().await.unwrap();
            let mut write = Box::pin($write);
            assert!(
                tokio::time::timeout(Duration::from_millis(10), &mut write)
                    .await
                    .is_err()
            );
            $check;
            drop(permit);
            tokio::time::timeout(Duration::from_secs(5), write)
                .await
                .unwrap()
                .unwrap();
        }};
    }

    admitted!(db.vector_insert("base", "a", &[1.0, 0.0], None), {
        assert!(db.document_get("base", "a").await.unwrap().is_none());
    });
    assert!(db.document_get("base", "a").await.unwrap().is_some());
    admitted!(db.vector_delete("base", "a"), {
        assert!(db.document_get("base", "a").await.unwrap().is_some());
    });
    assert!(db.document_get("base", "a").await.unwrap().is_none());

    admitted!(
        db.vector_insert_field("named", "embedding", "a", &[1.0, 0.0], None),
        {
            assert!(db.document_get("named", "a").await.unwrap().is_none());
        }
    );
    admitted!(db.vector_delete_field("named", "embedding", "a"), {
        assert!(db.document_get("named", "a").await.unwrap().is_some());
    });
    assert!(db.document_get("named", "a").await.unwrap().is_none());

    let vectors: &[(&str, &[f32])] = &[("a", &[1.0, 0.0]), ("b", &[0.0, 1.0])];
    admitted!(db.batch_vector_insert("batch", vectors), {
        assert!(db.document_get("batch", "a").await.unwrap().is_none());
        assert!(db.document_get("batch", "b").await.unwrap().is_none());
    });
    assert!(db.document_get("batch", "a").await.unwrap().is_some());
    assert!(db.document_get("batch", "b").await.unwrap().is_some());
}

#[tokio::test]
async fn cached_source_reads_report_the_retained_commit_error() {
    use nodedb_client::NodeDbGraph;
    use nodedb_types::document::Document;
    use nodedb_types::text_search::TextSearchParams;

    let storage = PagedbStorageMem::open_in_memory().await.unwrap();
    let db = NodeDbLite::open_with_config(
        storage,
        LiteConfig {
            auto_flush_ms: 0,
            sync_enabled: false,
            ..LiteConfig::default()
        },
    )
    .await
    .unwrap();
    db.document_put("docs", Document::new("a")).await.unwrap();
    let permit = db.fts_state.admit_exclusive().await.unwrap();
    db.fts_state
        .commits
        .fence("receipt unreadable. Reopen the database".into());
    assert!(
        db.document_get("docs", "a")
            .await
            .unwrap_err()
            .to_string()
            .contains("receipt unreadable")
    );
    assert!(
        db.vector_search("docs", &[1.0, 0.0], 1, None, None)
            .await
            .unwrap_err()
            .to_string()
            .contains("receipt unreadable")
    );
    assert!(
        db.text_search("docs", "body", "text", 1, TextSearchParams::default(), None)
            .await
            .unwrap_err()
            .to_string()
            .contains("receipt unreadable")
    );
    assert!(
        db.graph_stats(Some("docs"), None)
            .await
            .unwrap_err()
            .to_string()
            .contains("receipt unreadable")
    );
    assert!(
        db.execute_sql("SELECT * FROM docs", &[])
            .await
            .unwrap_err()
            .to_string()
            .contains("receipt unreadable")
    );
    drop(permit);
}
