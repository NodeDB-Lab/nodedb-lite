use super::*;
use crate::config::LiteConfig;
use crate::storage::pagedb_storage::PagedbStorageMem;
use crate::storage::pinned_read::SharedPin;
use crate::storage::snapshot_scope::with_snapshot_scope;

async fn open_db() -> std::sync::Arc<NodeDbLite<PagedbStorageMem>> {
    let storage = PagedbStorageMem::open_in_memory()
        .await
        .expect("open in-memory storage");
    NodeDbLite::open(storage).await.expect("open NodeDbLite")
}

async fn open_db_with_cache_capacity(cap: usize) -> std::sync::Arc<NodeDbLite<PagedbStorageMem>> {
    let storage = PagedbStorageMem::open_in_memory()
        .await
        .expect("open in-memory storage");
    let config = LiteConfig {
        kv_cache_capacity: cap,
        ..LiteConfig::default()
    };
    NodeDbLite::open_with_config(storage, config)
        .await
        .expect("open NodeDbLite with config")
}

/// Two consecutive gets on the same key: both return the same value.
/// The second read is served from the in-process cache.
#[tokio::test]
async fn cache_hits_on_repeated_get() {
    let db = open_db().await;
    db.kv_put("col", "key", b"hello").await.unwrap();
    // Prime the cache.
    db.kv_flush().await.unwrap();
    let v1 = db.kv_get("col", "key").await.unwrap();
    assert_eq!(v1.as_deref(), Some(b"hello".as_ref()));
    // Second get — served from cache.
    let v2 = db.kv_get("col", "key").await.unwrap();
    assert_eq!(v2.as_deref(), Some(b"hello".as_ref()));
    // Verify the cache actually holds the entry.
    assert_eq!(db.kv_local.cache.lock_or_recover().len(), 1);
}

/// After a put-get-put sequence the second get must return the new value,
/// not the stale cached one.
#[tokio::test]
async fn cache_invalidated_on_put() {
    let db = open_db().await;
    db.kv_put("col", "key", b"v1").await.unwrap();
    db.kv_flush().await.unwrap();
    let _ = db.kv_get("col", "key").await.unwrap(); // populate cache
    db.kv_put("col", "key", b"v2").await.unwrap();
    db.kv_flush().await.unwrap();
    let v = db.kv_get("col", "key").await.unwrap();
    assert_eq!(v.as_deref(), Some(b"v2".as_ref()));
}

/// After a put-get-delete sequence a subsequent get must return None.
#[tokio::test]
async fn cache_invalidated_on_delete() {
    let db = open_db().await;
    db.kv_put("col", "key", b"v").await.unwrap();
    db.kv_flush().await.unwrap();
    let _ = db.kv_get("col", "key").await.unwrap(); // populate cache
    db.kv_delete("col", "key").await.unwrap();
    db.kv_flush().await.unwrap();
    let v = db.kv_get("col", "key").await.unwrap();
    assert!(v.is_none(), "deleted key must not be returned from cache");
}

/// A key written with a very short TTL must not be served from cache after expiry.
#[tokio::test]
async fn expired_cached_value_evicted() {
    let db = open_db().await;
    // 1 ms TTL — expired almost immediately.
    db.kv_put_with_ttl("col", "key", b"v", 1).await.unwrap();
    db.kv_flush().await.unwrap();
    let _ = db.kv_get("col", "key").await.unwrap(); // may or may not cache
    // Sleep long enough that the deadline has definitely passed.
    tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    let v = db.kv_get("col", "key").await.unwrap();
    assert!(v.is_none(), "expired key must return None");
    // Cache must not hold the evicted entry.
    assert_eq!(
        db.kv_local.cache.lock_or_recover().len(),
        0,
        "expired entry must be evicted from cache"
    );
}

/// The cache must not grow beyond the configured capacity.
#[tokio::test]
async fn cache_capacity_eviction() {
    const CAP: usize = 5;
    let db = open_db_with_cache_capacity(CAP).await;
    let col = "cap_test";

    // Write N+10 keys and flush so they land in storage.
    for i in 0..(CAP + 10) {
        db.kv_put(col, &i.to_string(), b"x").await.unwrap();
    }
    db.kv_flush().await.unwrap();

    // Read all keys — each miss populates the cache.
    for i in 0..(CAP + 10) {
        let _ = db.kv_get(col, &i.to_string()).await.unwrap();
    }

    let cache_len = db.kv_local.cache.lock_or_recover().len();
    assert!(
        cache_len <= CAP,
        "cache must not exceed capacity {CAP}, got {cache_len}"
    );
}
#[tokio::test]
async fn lazy_expiry_preserves_a_newer_buffered_put() {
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
    let key = kv_key("cfg", b"k");
    db.storage
        .put(Namespace::Kv, &key, &encode_value(1, b"expired"))
        .await
        .unwrap();
    // The expired disk read precedes the newer buffered put.
    let expired = db.storage.get(Namespace::Kv, &key).await.unwrap().unwrap();
    assert!(is_expired(decode_value(&expired).unwrap().0));
    db.kv_put("cfg", "k", b"fresh").await.unwrap();
    db.kv_lazy_delete(key.clone()).await.unwrap();
    assert_eq!(
        db.kv_get("cfg", "k").await.unwrap(),
        Some(b"fresh".to_vec())
    );
    db.kv_flush().await.unwrap();
    let stored = db.storage.get(Namespace::Kv, &key).await.unwrap().unwrap();
    assert_eq!(decode_value(&stored).unwrap(), (0, b"fresh".as_slice()));
    db.shutdown().await;
}
#[tokio::test]
async fn fenced_source_gate_waiters_leave_buffer_and_storage_unchanged() {
    for operation in 0..3 {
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
        let key = kv_key("cfg", b"k");
        let original = encode_value(if operation == 2 { 1 } else { 0 }, b"original");
        db.storage
            .put(Namespace::Kv, &key, &original)
            .await
            .unwrap();
        let held = std::sync::Arc::clone(&db.kv_local.source_gate)
            .read_owned()
            .await;
        let writer_db = std::sync::Arc::clone(&db);
        let writer_key = key.clone();
        let mut writer = tokio::spawn(async move {
            match operation {
                0 => writer_db.kv_put("cfg", "k", b"replacement").await,
                1 => writer_db.kv_delete("cfg", "k").await.map(|_| ()),
                _ => writer_db.kv_lazy_delete(writer_key).await,
            }
        });
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(20), &mut writer)
                .await
                .is_err()
        );
        db.fts_state
            .commits
            .fence("unrelated source receipt remains unknown: close and reopen".into());
        assert!(
            tokio::time::timeout(std::time::Duration::from_secs(2), writer)
                .await
                .unwrap()
                .unwrap()
                .is_err()
        );
        assert!(db.kv_local.write_buf.lock_or_recover().ops.is_empty());
        assert!(db.kv_local.write_buf.lock_or_recover().overlay.is_empty());
        assert_eq!(
            db.storage.get(Namespace::Kv, &key).await.unwrap(),
            Some(original)
        );
        drop(held);
        db.shutdown().await;
    }
}

/// A pin of `db`'s storage at its latest commit.
async fn snapshot_pin(db: &NodeDbLite<PagedbStorageMem>) -> SharedPin {
    let pin = db
        .storage
        .begin_snapshot_read(&db.fts_state.commits.snapshots)
        .await
        .unwrap();
    SharedPin::new(pin)
}

/// A KV write inside a snapshot read refuses before it changes memory or storage.
#[tokio::test]
async fn a_write_inside_a_snapshot_read_is_refused() {
    let db = open_db().await;
    db.kv_put("col", "key", b"v1").await.unwrap();
    db.kv_flush().await.unwrap();
    let pin = snapshot_pin(&db).await;

    let refused = with_snapshot_scope(pin, db.kv_put("col", "key", b"v2")).await;
    let error = refused.err().map(|e| e.to_string()).unwrap_or_default();
    assert!(error.contains("snapshot"), "{error}");
    assert_eq!(
        db.kv_get("col", "key").await.unwrap().as_deref(),
        Some(b"v1".as_ref())
    );
}

/// A snapshot read that sees an expired row keeps the live row a later commit wrote.
#[tokio::test]
async fn a_snapshot_read_never_deletes_a_rewritten_expired_key() {
    let db = open_db().await;
    db.kv_put_with_ttl("col", "key", b"old", 1).await.unwrap();
    db.kv_flush().await.unwrap();
    let pin = snapshot_pin(&db).await;
    tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    db.kv_put("col", "key", b"fresh").await.unwrap();
    db.kv_flush().await.unwrap();

    let scoped = with_snapshot_scope(SharedPin::clone(&pin), db.kv_get("col", "key"))
        .await
        .unwrap();
    assert!(scoped.is_none(), "the pinned row is expired");
    assert_eq!(db.kv_local.cache.lock_or_recover().len(), 0);
    let scanned = with_snapshot_scope(pin, db.kv_range_scan("col", None, None, None))
        .await
        .unwrap();
    assert!(scanned.is_empty(), "the pinned row is expired");

    assert_eq!(
        db.kv_get("col", "key").await.unwrap().as_deref(),
        Some(b"fresh".as_ref())
    );
}

#[tokio::test]
async fn expired_scoped_pin_fails_kv_read_entrypoints_with_write_conflict() {
    use crate::storage::snapshot::{SnapshotCore, SnapshotLimits};
    use nodedb_types::error::ErrorCode;

    let db = open_db().await;
    db.kv_put("col", "key", b"v1").await.unwrap();
    db.kv_flush().await.unwrap();

    let limited = std::sync::Arc::new(SnapshotCore::with_limits(
        0,
        SnapshotLimits {
            max_open: 1,
            ..SnapshotLimits::default()
        },
    ));
    let first = SharedPin::new(db.storage.begin_snapshot_read(&limited).await.unwrap());
    let _second = SharedPin::new(db.storage.begin_snapshot_read(&limited).await.unwrap());

    let get_err = with_snapshot_scope(SharedPin::clone(&first), db.kv_get("col", "key"))
        .await
        .unwrap_err();
    assert_eq!(get_err.code(), ErrorCode::WRITE_CONFLICT);

    let range_err = with_snapshot_scope(
        SharedPin::clone(&first),
        db.kv_range_scan("col", None, None, None),
    )
    .await
    .unwrap_err();
    assert_eq!(range_err.code(), ErrorCode::WRITE_CONFLICT);

    let scan_err = with_snapshot_scope(SharedPin::clone(&first), db.kv_scan("col", "", 10))
        .await
        .unwrap_err();
    assert_eq!(scan_err.code(), ErrorCode::WRITE_CONFLICT);

    let keys_err = with_snapshot_scope(first, db.kv_keys("col"))
        .await
        .unwrap_err();
    assert_eq!(keys_err.code(), ErrorCode::WRITE_CONFLICT);
}
