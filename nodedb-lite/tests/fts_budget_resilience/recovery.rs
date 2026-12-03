// SPDX-License-Identifier: Apache-2.0

use nodedb_client::NodeDb;
use nodedb_lite::nodedb::OverallStatus;
use nodedb_lite::sync::{PendingFtsOperation, SyncDelegate};
use nodedb_lite::{Encryption, NodeDbLite, PagedbStorageDefault};

use super::support::{
    assert_fts_suspended_error, doc_with, mem_config, open_mem, search_hits,
    suspend_big_collection, unique_vocab_text,
};

#[tokio::test]
async fn lease_reclamation_across_shrink_delete_truncate_and_purge() {
    let db = open_mem(mem_config(4 * 1024 * 1024, 1, false)).await;

    // 1) Overwrite shrink & delete reclaim FTS memory without triggering suspension.
    let huge = unique_vocab_text("shrinktok", 55);
    db.document_put("docs", doc_with("d1", &[("body", &huge)]))
        .await
        .expect("put large doc");
    let after_large = db.health().memory.engines.fts.used_bytes;

    db.document_put("docs", doc_with("d1", &[("body", "tiny")]))
        .await
        .expect("overwrite shrink");
    db.flush()
        .await
        .expect("flush purges transient overwrite history");
    assert_eq!(db.health().status, OverallStatus::Healthy);
    assert_eq!(
        search_hits(&db, "docs", "", "tiny")
            .await
            .expect("docs still searchable after shrink"),
        ["d1"]
    );
    let after_shrink = db.health().memory.engines.fts.used_bytes;
    assert!(
        after_shrink < after_large / 3,
        "overwrite shrink failed: after_shrink={after_shrink}, after_large={after_large}"
    );

    db.document_delete("docs", "d1").await.expect("delete d1");
    db.flush()
        .await
        .expect("flush purges transient delete history");
    let after_delete = db.health().memory.engines.fts.used_bytes;
    assert!(
        after_delete < after_shrink,
        "delete failed to reclaim live bytes: after_delete={after_delete}, after_shrink={after_shrink}"
    );

    // 2) document_purge reclaims bitemporal history FTS memory immediately.
    db.execute_sql("CREATE COLLECTION hist WITH (bitemporal=true)", &[])
        .await
        .expect("create bitemporal");
    let v1 = unique_vocab_text("histv1", 50);
    db.document_put("hist", doc_with("h1", &[("body", &v1)]))
        .await
        .expect("put v1");
    db.document_put("hist", doc_with("h1", &[("body", "v2short")]))
        .await
        .expect("put v2");
    db.flush()
        .await
        .expect("flush keeps bitemporal FTS history");
    let before_purge = db.health().memory.engines.fts.used_bytes;
    db.document_purge("hist", "h1")
        .await
        .expect("document_purge");
    let after_purge = db.health().memory.engines.fts.used_bytes;
    assert!(
        after_purge < before_purge,
        "document_purge failed to reclaim FTS memory: before={before_purge}, after={after_purge}"
    );

    // 3) TRUNCATE clears suspension and allows indexing again.
    suspend_big_collection(&db).await;
    assert_eq!(db.health().engines.text_suspended_count, 1);

    db.execute_sql("TRUNCATE TABLE big", &[])
        .await
        .expect("truncate suspended collection");
    assert_eq!(db.health().engines.text_suspended_count, 0);
    assert_eq!(db.health().status, OverallStatus::Healthy);

    db.document_put("big", doc_with("fresh", &[("body", "aftertruncate")]))
        .await
        .expect("put after truncate");
    assert_eq!(
        search_hits(&db, "big", "", "aftertruncate")
            .await
            .expect("search after truncate"),
        ["fresh"]
    );
}

#[tokio::test]
async fn reopen_recovery_constrained_reopen_larger_reopen_and_narrowed_search_index() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path_narrow = dir.path().join("narrow.db");
    let path_grow = dir.path().join("grow.db");

    for path in [&path_narrow, &path_grow] {
        let db = NodeDbLite::<PagedbStorageDefault>::open_at_path_with_config(
            path,
            Encryption::Plaintext,
            mem_config(2 * 1024 * 1024, 1, false),
        )
        .await
        .expect("open initial disk db");
        db.document_put("small", doc_with("s1", &[("body", "smalltoken")]))
            .await
            .expect("put small");
        suspend_big_collection(&db).await;
        db.flush().await.expect("flush");
        db.shutdown().await;
    }

    // Reopen path_narrow under SAME tight budget -> succeeds Degraded, then narrow via CREATE SEARCH INDEX.
    {
        let db = NodeDbLite::<PagedbStorageDefault>::open_at_path_with_config(
            &path_narrow,
            Encryption::Plaintext,
            mem_config(2 * 1024 * 1024, 1, false),
        )
        .await
        .expect("reopen with constrained budget must succeed");
        let h = db.health();
        assert_eq!(h.status, OverallStatus::Degraded);
        assert_eq!(h.engines.fts_degraded_collections, vec!["big".to_owned()]);
        assert_eq!(
            search_hits(&db, "small", "", "smalltoken")
                .await
                .expect("small works"),
            ["s1"]
        );
        assert_fts_suspended_error(
            &search_hits(&db, "big", "", "narrowtoken")
                .await
                .expect_err("big suspended"),
        );

        db.execute_sql("CREATE SEARCH INDEX ON big(title)", &[])
            .await
            .expect("narrow search index clears suspension");
        let recovered = db.health();
        assert_eq!(recovered.status, OverallStatus::Healthy);
        assert_eq!(recovered.engines.text_suspended_count, 0);
        assert!(recovered.engines.fts_degraded_collections.is_empty());

        assert!(
            !search_hits(&db, "big", "title", "narrowtoken")
                .await
                .expect("narrowed title index works")
                .is_empty()
        );
        assert!(
            search_hits(&db, "big", "", "titlemarker")
                .await
                .expect("whole doc excludes body")
                .is_empty()
        );
        db.shutdown().await;
    }

    // Reopen path_grow under LARGER budget -> rebuilds big automatically to Healthy.
    {
        let db = NodeDbLite::<PagedbStorageDefault>::open_at_path_with_config(
            &path_grow,
            Encryption::Plaintext,
            mem_config(64 * 1024 * 1024, 8, false),
        )
        .await
        .expect("reopen with larger budget");
        let h = db.health();
        assert_eq!(h.status, OverallStatus::Healthy);
        assert_eq!(h.engines.text_suspended_count, 0);
        assert!(h.engines.fts_degraded_collections.is_empty());
        assert!(
            !search_hits(&db, "big", "", "titlemarker")
                .await
                .expect("big rebuilt")
                .is_empty()
        );
        db.shutdown().await;
    }
}

#[tokio::test]
async fn sync_outbound_queue_preserves_fts_operations_while_suspended() {
    let db = open_mem(mem_config(2 * 1024 * 1024, 1, true)).await;
    suspend_big_collection(&db).await;

    db.document_put("big", doc_with("sync_doc", &[("body", "syncpreserved")]))
        .await
        .expect("put while suspended with sync_enabled");
    db.document_delete("big", "b0")
        .await
        .expect("delete while suspended with sync_enabled");
    db.flush().await.expect("flush staging to outbound");

    let ops = SyncDelegate::pending_fts_operations(&*db)
        .await
        .expect("pending_fts_operations");
    let has_index = ops.iter().any(|op| {
        matches!(
            op,
            PendingFtsOperation::Index { entry, .. }
                if entry.collection == "big"
                    && entry.doc_id == "sync_doc"
                    && entry.fields.iter().any(|(_, text)| text.contains("syncpreserved"))
        )
    });
    let has_delete = ops.iter().any(|op| {
        matches!(
            op,
            PendingFtsOperation::Delete { entry, .. }
                if entry.collection == "big" && entry.doc_id == "b0"
        )
    });
    assert!(
        has_index,
        "missing PendingFtsOperation::Index for sync_doc: {ops:?}"
    );
    assert!(
        has_delete,
        "missing PendingFtsOperation::Delete for b0: {ops:?}"
    );
}
