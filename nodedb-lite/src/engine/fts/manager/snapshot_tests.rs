// SPDX-License-Identifier: Apache-2.0

//! Snapshot cut isolation tests for FTS reads at `O_C`.

use std::collections::{HashMap, HashSet};

use nodedb_client::NodeDb;
use nodedb_types::Value;
use nodedb_types::document::Document;
use nodedb_types::error::ErrorCode;
use nodedb_types::text_search::{QueryMode, TextSearchParams};

use super::registry::test_governor;
use super::stamp::TextStamp;
use super::{CutScope, FtsCollectionManager};
use crate::error::LiteError;
use crate::nodedb::LockExt;
use crate::storage::engine::StorageEngine;
use crate::storage::pinned_read::{PinnedRead, SharedPin};
use crate::storage::publish_hook::CommitId;
use crate::storage::snapshot::SnapshotCore;
use crate::storage::snapshot_scope::with_snapshot_scope;
use crate::{LiteConfig, NodeDbLite, PagedbStorageMem};

const DEFAULT_PARAMS: TextSearchParams = TextSearchParams {
    fuzzy: false,
    mode: QueryMode::Or,
};

fn body(text: &str) -> HashMap<String, Value> {
    HashMap::from([("body".to_owned(), Value::String(text.to_owned()))])
}

fn sorted_ids(hits: Vec<super::registry::FtsResult>) -> Vec<String> {
    let mut ids: Vec<String> = hits.into_iter().map(|hit| hit.doc_id).collect();
    ids.sort();
    ids
}

fn doc(id: &str, text: &str) -> Document {
    let mut document = Document::new(id);
    document.set("body", Value::String(text.to_owned()));
    document
}

#[tokio::test]
async fn fts_manager_snapshot_scope_isolates_reads_and_clamps_explicit_cuts() {
    let snapshots = SnapshotCore::for_tests();
    let mut mgr = FtsCollectionManager::new(test_governor());
    mgr.index_document_fields_at("c", "d1", &body("quick brown fox"), TextStamp::kept(10))
        .expect("index d1");
    mgr.index_document_fields_at("c", "d2", &body("quick green turtle"), TextStamp::kept(12))
        .expect("index d2");
    snapshots.publish_ordinal(15);

    let pin = SharedPin::new(PinnedRead::unpinned(snapshots.capture(CommitId::new(1))));
    assert_eq!(pin.cut().ordinal, 15);

    // Post-capture writes advance live state beyond O_C = 15.
    mgr.index_document_fields_at("c", "d1", &body("silent white owl"), TextStamp::kept(20))
        .expect("rewrite d1");
    mgr.remove_document_fields_at("c", "d2", TextStamp::kept(21))
        .expect("remove d2");
    mgr.index_document_fields_at("c", "d3", &body("quick brown fox"), TextStamp::kept(22))
        .expect("insert d3");

    with_snapshot_scope(SharedPin::clone(&pin), async {
        assert_eq!(
            sorted_ids(
                mgr.search("c", "", "quick", 10, &DEFAULT_PARAMS)
                    .expect("search")
            ),
            ["d1", "d2"]
        );
        let allowed = HashSet::from(["d1".to_owned(), "d3".to_owned()]);
        assert_eq!(
            sorted_ids(
                mgr.search_with_allowed("c", "", "quick", 10, &DEFAULT_PARAMS, &allowed)
                    .expect("allowed search")
            ),
            ["d1"]
        );

        let mut scores = mgr
            .scan_all_with_scores("c", "", "brown", &DEFAULT_PARAMS, None)
            .expect("scan_all_with_scores");
        scores.sort_by(|a, b| a.0.cmp(&b.0));
        assert_eq!(scores.len(), 2);
        assert_eq!(scores[0].0, "d1");
        assert!(scores[0].1 > 0.0);
        assert_eq!(scores[1], ("d2".to_owned(), 0.0));

        assert_eq!(
            sorted_ids(
                mgr.phrase_search(
                    "c",
                    "",
                    &["quick".into(), "brown".into()],
                    10,
                    &DEFAULT_PARAMS
                )
                .expect("phrase search")
            ),
            ["d1"]
        );
        assert!(
            mgr.phrase_search(
                "c",
                "",
                &["white".into(), "owl".into()],
                10,
                &DEFAULT_PARAMS
            )
            .expect("post-capture phrase")
            .is_empty()
        );

        // Explicit *_at cut past O_C clamps down to pin.cut().ordinal.
        let future = CutScope {
            params: &DEFAULT_PARAMS,
            allowed: None,
            at: 999,
        };
        assert_eq!(
            sorted_ids(
                mgr.search_at("c", "", "quick", 10, future)
                    .expect("clamped search")
            ),
            ["d1", "d2"]
        );
        assert_eq!(
            sorted_ids(
                mgr.phrase_search_at("c", "", &["quick".into(), "brown".into()], 10, future)
                    .expect("clamped phrase")
            ),
            ["d1"]
        );
        let clamped_scores = mgr
            .scan_all_with_scores_at("c", "", "owl", future)
            .expect("clamped score scan");
        assert!(
            clamped_scores
                .iter()
                .all(|(id, score)| id != "d3" && *score == 0.0)
        );
    })
    .await;

    // Structural epoch change invalidates the open pin for that collection.
    snapshots.bump_structural("c");
    with_snapshot_scope(pin, async {
        assert!(matches!(
            mgr.search("c", "", "quick", 10, &DEFAULT_PARAMS),
            Err(LiteError::SnapshotInvalidated { ref collection }) if collection == "c"
        ));
    })
    .await;
}

#[tokio::test]
async fn nodedb_fts_snapshot_isolates_api_and_sql_text_reads() {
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

    db.document_put("notes", doc("d1", "alpha fox"))
        .await
        .expect("put d1");
    db.document_put("notes", doc("d2", "beta fox"))
        .await
        .expect("put d2");

    let pin = SharedPin::new(
        db.storage
            .begin_snapshot_read(&db.fts_state.commits.snapshots)
            .await
            .expect("pin"),
    );

    db.document_put("notes", doc("d1", "omega wolf"))
        .await
        .expect("overwrite d1");
    db.document_delete("notes", "d2").await.expect("delete d2");
    db.document_put("notes", doc("d3", "alpha fox"))
        .await
        .expect("insert d3");
    // Flush must preserve versions visible to the open pin.
    db.flush().await.expect("flush while pinned");

    with_snapshot_scope(SharedPin::clone(&pin), async {
        let mut api_alpha: Vec<String> = db
            .text_search("notes", "", "alpha", 10, DEFAULT_PARAMS, None)
            .await
            .expect("text_search alpha")
            .into_iter()
            .map(|r| r.id)
            .collect();
        api_alpha.sort();
        assert_eq!(api_alpha, ["d1"]);

        let mut field_fox: Vec<String> = db
            .text_search("notes", "body", "fox", 10, DEFAULT_PARAMS, None)
            .await
            .expect("text_search body fox")
            .into_iter()
            .map(|r| r.id)
            .collect();
        field_fox.sort();
        assert_eq!(field_fox, ["d1", "d2"]);

        let sql_alpha = db
            .execute_sql(
                "SELECT id FROM notes WHERE text_match(body, 'alpha') ORDER BY id",
                &[],
            )
            .await
            .expect("sql text_match alpha");
        assert_eq!(sql_alpha.rows.len(), 1);
        assert_eq!(sql_alpha.rows[0][0], Value::String("d1".into()));

        let sql_omega = db
            .execute_sql("SELECT id FROM notes WHERE text_match(body, 'omega')", &[])
            .await
            .expect("sql text_match omega");
        assert!(sql_omega.rows.is_empty());
    })
    .await;

    // Latest view sees post-capture state.
    let mut latest_alpha: Vec<String> = db
        .text_search("notes", "", "alpha", 10, DEFAULT_PARAMS, None)
        .await
        .expect("latest text_search")
        .into_iter()
        .map(|r| r.id)
        .collect();
    latest_alpha.sort();
    assert_eq!(latest_alpha, ["d3"]);

    // Structural bump invalidates open pin via public error mapping.
    db.fts_state.commits.snapshots.bump_structural("notes");
    with_snapshot_scope(pin, async {
        let err = db
            .text_search("notes", "", "alpha", 10, DEFAULT_PARAMS, None)
            .await
            .expect_err("invalidated pin");
        assert_eq!(err.code(), ErrorCode::WRITE_CONFLICT);
    })
    .await;

    // Touch lock extension in case manager direct check inspects post-flush live state.
    assert!(
        !db.fts_state
            .manager
            .lock_or_recover()
            .search("notes", "", "omega", 10, &DEFAULT_PARAMS)
            .expect("live search")
            .is_empty()
    );
    db.shutdown().await;
}
