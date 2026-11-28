// SPDX-License-Identifier: Apache-2.0

//! The bitemporal document history storage layer, at chosen ordinals.
//!
//! These tests lay out versions with the test-only fixtures in
//! `ops::write`, which stamp the caller's ordinal with no write admission.
//! The storage-layer tests read them back through `ops::read`. The API tests
//! read them through the public `NodeDb` trait.

use nodedb_client::NodeDb;

use super::ops::{
    is_bitemporal, set_bitemporal, versioned_get_as_of, versioned_get_current, versioned_put,
    versioned_tombstone,
};
use crate::NodeDbLite;
use crate::storage::pagedb_storage::PagedbStorageMem;

async fn open_storage() -> PagedbStorageMem {
    PagedbStorageMem::open_in_memory()
        .await
        .expect("open in-memory storage")
}

/// Open a db and return a cloned storage handle for direct writes.
async fn open_db_with_storage() -> (
    std::sync::Arc<NodeDbLite<PagedbStorageMem>>,
    PagedbStorageMem,
) {
    let storage = PagedbStorageMem::open_in_memory().await.unwrap();
    let storage_clone = storage.clone();
    let db = NodeDbLite::open(storage).await.unwrap();
    (db, storage_clone)
}

// ---------------------------------------------------------------------------
// set_then_is_bitemporal
// ---------------------------------------------------------------------------

/// `set_bitemporal` followed by `is_bitemporal` returns the value that was set.
#[tokio::test]
async fn set_then_is_bitemporal() {
    let s = open_storage().await;

    // Default is false.
    assert!(!is_bitemporal(&s, "docs").await.unwrap());

    // Set to true and read back.
    set_bitemporal(&s, "docs", true).await.unwrap();
    assert!(is_bitemporal(&s, "docs").await.unwrap());

    // Set back to false and read back.
    set_bitemporal(&s, "docs", false).await.unwrap();
    assert!(!is_bitemporal(&s, "docs").await.unwrap());
}

// ---------------------------------------------------------------------------
// is_bitemporal_default_false
// ---------------------------------------------------------------------------

/// A collection that has never been explicitly flagged returns `false`.
#[tokio::test]
async fn is_bitemporal_default_false() {
    let s = open_storage().await;
    assert!(!is_bitemporal(&s, "never_seen_collection").await.unwrap());
}

// ---------------------------------------------------------------------------
// put_then_get_current_round_trips_body
// ---------------------------------------------------------------------------

/// Writing a document version and reading it back yields the original body.
#[tokio::test]
async fn put_then_get_current_round_trips_body() {
    let s = open_storage().await;
    let body = b"msgpack_encoded_document";
    // System time is a nanosecond ordinal in millisecond 1_000.
    let system_from = 1_000 * nodedb_types::NANOS_PER_MS + 42;
    versioned_put(&s, "articles", "doc-1", body, system_from, None, None)
        .await
        .unwrap();

    let version = versioned_get_current(&s, "articles", "doc-1")
        .await
        .unwrap()
        .expect("should have a live version");

    assert_eq!(version.body, body);
    assert!(version.is_live());
    // valid_from defaults to the millisecond of system_from.
    assert_eq!(version.valid_from_ms, 1_000);
    assert_eq!(version.valid_until_ms, i64::MAX);
}

// ---------------------------------------------------------------------------
// put_then_tombstone_then_get_current_returns_none
// ---------------------------------------------------------------------------

/// Writing a tombstone after a live version makes `versioned_get_current`
/// return `None`.
#[tokio::test]
async fn put_then_tombstone_then_get_current_returns_none() {
    let s = open_storage().await;
    versioned_put(&s, "docs", "d1", b"body", 100, None, None)
        .await
        .unwrap();
    versioned_tombstone(&s, "docs", "d1", 200, None)
        .await
        .unwrap();

    let result = versioned_get_current(&s, "docs", "d1").await.unwrap();
    assert!(result.is_none(), "tombstoned document must not be returned");
}

// ---------------------------------------------------------------------------
// as_of_returns_version_visible_at_that_time
// ---------------------------------------------------------------------------

/// Two versions written at t=100 and t=200. `as_of` queries return the
/// correct version at each point in system time.
#[tokio::test]
async fn as_of_returns_version_visible_at_that_time() {
    let s = open_storage().await;

    // v1 written at system_from = 100.
    versioned_put(&s, "docs", "d1", b"v1_body", 100, None, None)
        .await
        .unwrap();
    // v2 written at system_from = 200.
    versioned_put(&s, "docs", "d1", b"v2_body", 200, None, None)
        .await
        .unwrap();

    // as_of(150) → v1 visible (100 <= 150, 200 > 150).
    let v = versioned_get_as_of(&s, "docs", "d1", 150, None)
        .await
        .unwrap()
        .expect("v1 must be visible at t=150");
    assert_eq!(v.body, b"v1_body");

    // as_of(250) → v2 visible (most recent, 200 <= 250).
    let v = versioned_get_as_of(&s, "docs", "d1", 250, None)
        .await
        .unwrap()
        .expect("v2 must be visible at t=250");
    assert_eq!(v.body, b"v2_body");

    // as_of(50) → nothing (100 > 50).
    let v = versioned_get_as_of(&s, "docs", "d1", 50, None)
        .await
        .unwrap();
    assert!(v.is_none(), "no version should exist before t=100");
}

// ---------------------------------------------------------------------------
// as_of_with_valid_time_filter
// ---------------------------------------------------------------------------

/// A document written with explicit valid_from=300, valid_until=500.
///
/// - `valid_time_ms = 400` → within range, returns the document.
/// - `valid_time_ms = 200` → before valid_from, returns None.
/// - `valid_time_ms = 600` → at or after valid_until, returns None.
#[tokio::test]
async fn as_of_with_valid_time_filter() {
    let s = open_storage().await;

    // System time 1000, valid window [300, 500).
    versioned_put(
        &s,
        "events",
        "e1",
        b"event_body",
        1_000,
        Some(300),
        Some(500),
    )
    .await
    .unwrap();

    // valid_time 400 is within [300, 500).
    let v = versioned_get_as_of(&s, "events", "e1", 2_000, Some(400))
        .await
        .unwrap()
        .expect("event valid at valid_time=400");
    assert_eq!(v.body, b"event_body");

    // valid_time 200 is before valid_from=300.
    let v = versioned_get_as_of(&s, "events", "e1", 2_000, Some(200))
        .await
        .unwrap();
    assert!(v.is_none(), "valid_time 200 is before valid_from 300");

    // valid_time 600 is at or after valid_until=500.
    let v = versioned_get_as_of(&s, "events", "e1", 2_000, Some(600))
        .await
        .unwrap();
    assert!(v.is_none(), "valid_time 600 is at or after valid_until 500");

    // Boundary: valid_time 500 is exactly at valid_until (exclusive).
    let v = versioned_get_as_of(&s, "events", "e1", 2_000, Some(500))
        .await
        .unwrap();
    assert!(v.is_none(), "valid_time 500 == valid_until is excluded");
}

// ---------------------------------------------------------------------------
// put_v1_then_v2_then_get_as_of_returns_correct_version
// ---------------------------------------------------------------------------

/// Two versions written at controlled timestamps via the storage layer.
/// AS-OF queries through the public API return the correct version at each
/// point in system time.
#[tokio::test]
async fn put_v1_then_v2_then_get_as_of_returns_correct_version() {
    let (db, storage) = open_db_with_storage().await;

    db.execute_sql("CREATE COLLECTION bt_asof WITH (bitemporal=true)", &[])
        .await
        .unwrap();

    // System time is a nanosecond ordinal: millisecond `ms` starts at
    // `ms * NANOS_PER_MS`.
    let ms = |ms: i64| ms * nodedb_types::NANOS_PER_MS;

    // Write v1 in millisecond 100 directly via the storage layer.
    let body_v1 =
        nodedb_types::json_msgpack::json_to_msgpack_or_empty(&serde_json::json!({"version": "v1"}));
    versioned_put(&storage, "bt_asof", "doc1", &body_v1, ms(100), None, None)
        .await
        .unwrap();

    // Write v2 in millisecond 200 directly via the storage layer.
    let body_v2 =
        nodedb_types::json_msgpack::json_to_msgpack_or_empty(&serde_json::json!({"version": "v2"}));
    versioned_put(&storage, "bt_asof", "doc1", &body_v2, ms(200), None, None)
        .await
        .unwrap();

    // AS-OF t=150: v1 is visible (100 <= 150 < 200).
    let v1 = db
        .document_get_as_of("bt_asof", "doc1", Some(150), None)
        .await
        .unwrap()
        .expect("v1 must be visible at t=150");
    assert_eq!(v1.get_str("version"), Some("v1"));

    // AS-OF t=250: v2 is visible (most recent, 200 <= 250).
    let v2 = db
        .document_get_as_of("bt_asof", "doc1", Some(250), None)
        .await
        .unwrap()
        .expect("v2 must be visible at t=250");
    assert_eq!(v2.get_str("version"), Some("v2"));
}

// ---------------------------------------------------------------------------
// delete_on_bitemporal_appends_tombstone_not_hard_delete
// ---------------------------------------------------------------------------

/// After a tombstone on a bitemporal collection:
/// - `document_get` returns `None` (tombstone wins for current reads).
/// - `document_get_as_of(t_before_delete)` still returns the document.
#[tokio::test]
async fn delete_on_bitemporal_appends_tombstone_not_hard_delete() {
    let (db, storage) = open_db_with_storage().await;

    db.execute_sql("CREATE COLLECTION bt_delete WITH (bitemporal=true)", &[])
        .await
        .unwrap();

    // Write a live version at t=100 directly via storage.
    let body =
        nodedb_types::json_msgpack::json_to_msgpack_or_empty(&serde_json::json!({"name": "alive"}));
    let ms = |ms: i64| ms * nodedb_types::NANOS_PER_MS;
    versioned_put(&storage, "bt_delete", "doc1", &body, ms(100), None, None)
        .await
        .unwrap();

    // Append a tombstone at t=200 via storage to simulate a timed delete.
    versioned_tombstone(&storage, "bt_delete", "doc1", ms(200), None)
        .await
        .unwrap();

    // Current get via trait returns None (tombstone wins).
    let current = db.document_get("bt_delete", "doc1").await.unwrap();
    assert!(
        current.is_none(),
        "document must not be returned after tombstone"
    );

    // AS-OF t=150 (before the tombstone at t=200) still returns the doc.
    let historical = db
        .document_get_as_of("bt_delete", "doc1", Some(150), None)
        .await
        .unwrap()
        .expect("document must be visible before tombstone timestamp");
    assert_eq!(historical.get_str("name"), Some("alive"));
}
