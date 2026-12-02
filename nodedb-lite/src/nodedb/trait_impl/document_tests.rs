// SPDX-License-Identifier: Apache-2.0

use crate::{LiteConfig, NodeDbLite, PagedbStorageMem};
use nodedb_client::NodeDb;
use nodedb_types::document::Document;
use nodedb_types::value::Value;

#[tokio::test]
async fn document_write_waits_for_admission_and_nested_sql_writes_finish() {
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
    let mut doc = Document::new("a");
    doc.set("body", Value::String("coordinated source".into()));
    let permit = db.fts_state.admit_exclusive().await.unwrap();
    let mut write = Box::pin(db.document_put("docs", doc));
    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(10), &mut write)
            .await
            .is_err()
    );
    assert!(db.document_get("docs", "a").await.unwrap().is_none());
    drop(permit);
    write.await.unwrap();
    assert!(db.document_get("docs", "a").await.unwrap().is_some());
    db.execute_sql("CREATE COLLECTION copied", &[])
        .await
        .unwrap();
    let result = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        db.execute_sql("INSERT INTO copied SELECT * FROM docs", &[]),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(result.rows_affected, 1);
}

/// `[from, until)` with `from >= until` holds no instant. The put is
/// refused as a data exception and writes no version.
#[tokio::test]
async fn an_empty_valid_interval_is_refused() {
    let storage = PagedbStorageMem::open_in_memory().await.unwrap();
    let db = NodeDbLite::open(storage).await.unwrap();
    db.execute_sql("CREATE COLLECTION docs WITH (bitemporal=true)", &[])
        .await
        .unwrap();
    for (from_ms, until_ms) in [(200, 200), (200, 100)] {
        let mut doc = Document::new("a");
        doc.set("body", Value::String("empty".into()));
        let err = db
            .document_put_with_valid_time("docs", doc, Some(from_ms), Some(until_ms))
            .await
            .expect_err("an empty interval is refused");
        assert_eq!(
            err.code(),
            nodedb_types::error::ErrorCode::DATA_EXCEPTION,
            "{err}"
        );
    }
    assert!(db.document_get("docs", "a").await.unwrap().is_none());
}

/// A put that names an interval queues its own delta carrying it, since
/// a CRDT row body holds no valid time. Two puts with different
/// intervals never share a delta, and a plain put names none.
#[tokio::test]
async fn a_named_interval_rides_its_own_pending_delta() {
    let storage = PagedbStorageMem::open_in_memory().await.unwrap();
    let db = NodeDbLite::open(storage).await.unwrap();
    db.execute_sql("CREATE COLLECTION docs WITH (bitemporal=true)", &[])
        .await
        .unwrap();
    for (id, from_ms, until_ms) in [("a", Some(100), Some(200)), ("b", Some(300), None)] {
        let mut doc = Document::new(id);
        doc.set("body", Value::String(id.into()));
        db.document_put_with_valid_time("docs", doc, from_ms, until_ms)
            .await
            .unwrap();
    }
    let mut plain = Document::new("c");
    plain.set("body", Value::String("c".into()));
    db.document_put("docs", plain).await.unwrap();

    let named: Vec<(String, Option<i64>, Option<i64>)> = db
        .pending_crdt_deltas()
        .unwrap()
        .into_iter()
        .filter(|delta| delta.collection == "docs")
        .map(|delta| (delta.document_id, delta.valid_from_ms, delta.valid_until_ms))
        .collect();
    assert_eq!(
        named,
        vec![
            ("a".to_string(), Some(100), Some(200)),
            ("b".to_string(), Some(300), None),
            ("c".to_string(), None, None),
        ]
    );
}

async fn bitemporal_db() -> std::sync::Arc<NodeDbLite<PagedbStorageMem>> {
    let storage = PagedbStorageMem::open_in_memory().await.unwrap();
    let db = NodeDbLite::open(storage).await.unwrap();
    db.execute_sql("CREATE COLLECTION docs WITH (bitemporal=true)", &[])
        .await
        .unwrap();
    db
}

fn body(id: &str, text: &str) -> Document {
    let mut doc = Document::new(id);
    doc.set("body", Value::String(text.into()));
    doc
}

/// Whether `id` is visible at valid time `vt` in the current version.
async fn visible_at(db: &NodeDbLite<PagedbStorageMem>, id: &str, vt: i64) -> bool {
    db.document_get_as_of("docs", id, None, Some(vt))
        .await
        .unwrap()
        .is_some()
}

/// A put with no bounds is valid for all time, `[i64::MIN, i64::MAX)`,
/// so it is visible at a valid time before the put ran.
#[tokio::test]
async fn a_plain_put_is_valid_for_all_time() {
    let db = bitemporal_db().await;
    db.document_put("docs", body("a", "plain")).await.unwrap();
    for vt in [i64::MIN, -1, 0, 1_000, i64::MAX - 1] {
        assert!(visible_at(&db, "a", vt).await, "valid time {vt}");
    }
}

/// A plain put replaces the whole document, so it replaces a bounded
/// interval with all time.
#[tokio::test]
async fn a_plain_put_over_a_bounded_row_restores_all_time() {
    let db = bitemporal_db().await;
    db.document_put_with_valid_time("docs", body("a", "bounded"), Some(100), Some(200))
        .await
        .unwrap();
    assert!(!visible_at(&db, "a", 50).await);
    db.document_put("docs", body("a", "plain")).await.unwrap();
    assert!(visible_at(&db, "a", 50).await);
    assert!(visible_at(&db, "a", 250).await);
}

/// A vector merge keeps the row's fields, so it keeps the row's stored
/// interval too.
#[tokio::test]
async fn a_vector_merge_keeps_the_stored_interval() {
    let db = bitemporal_db().await;
    db.document_put_with_valid_time("docs", body("a", "bounded"), Some(100), Some(200))
        .await
        .unwrap();
    db.vector_insert("docs", "a", &[1.0, 0.0], None)
        .await
        .unwrap();
    assert!(visible_at(&db, "a", 150).await);
    assert!(!visible_at(&db, "a", 50).await);
    assert!(!visible_at(&db, "a", 250).await);
    let row = db
        .document_get_as_of("docs", "a", None, Some(150))
        .await
        .unwrap()
        .expect("the merged row is current at 150");
    assert_eq!(row.get("body"), Some(&Value::String("bounded".into())));
}

/// A vector merge onto a row with no version starts it at all time.
#[tokio::test]
async fn a_vector_merge_onto_a_new_row_is_valid_for_all_time() {
    let db = bitemporal_db().await;
    db.vector_insert("docs", "a", &[1.0, 0.0], None)
        .await
        .unwrap();
    assert!(visible_at(&db, "a", 0).await);
    assert!(visible_at(&db, "a", i64::MIN).await);
}

/// `document_put_with_vector` replaces the document, so the row takes
/// all time even over a bounded interval.
#[tokio::test]
async fn a_put_with_vector_restores_all_time() {
    let db = bitemporal_db().await;
    db.document_put_with_valid_time("docs", body("a", "bounded"), Some(100), Some(200))
        .await
        .unwrap();
    db.document_put_with_vector("docs", body("a", "replaced"), "docs", "a", &[1.0, 0.0])
        .await
        .unwrap();
    assert!(visible_at(&db, "a", 50).await);
    assert!(visible_at(&db, "a", 250).await);
}

/// A delete ends the row at every valid time.
#[tokio::test]
async fn a_delete_hides_the_row_at_every_valid_time() {
    let db = bitemporal_db().await;
    db.document_put("docs", body("a", "plain")).await.unwrap();
    db.document_delete("docs", "a").await.unwrap();
    for vt in [i64::MIN, 0, i64::MAX - 1] {
        assert!(!visible_at(&db, "a", vt).await, "valid time {vt}");
    }
}
