// SPDX-License-Identifier: Apache-2.0

//! Regression tests for KV memory governance (`#67`), pagedb buffer pool
//! sizing (`#68`), and bounded-batch / background KV TTL expiration (`#69`).

use nodedb_mem::{EngineId, PressureLevel};
use nodedb_types::Namespace;

use crate::config::LiteConfig;
use crate::nodedb::NodeDbLite;
use crate::nodedb::collection::kv::{encode_value, kv_key};
use crate::storage::engine::StorageEngine;
use crate::storage::pagedb_storage::{PagedbOpenConfig, PagedbStorageMem};

#[tokio::test]
async fn kv_write_buffer_charges_governor_and_rejects_at_emergency() {
    let storage = PagedbStorageMem::open_in_memory().await.unwrap();
    let db = NodeDbLite::open_with_config(
        storage,
        LiteConfig {
            // 8 MiB * 2% = 160 KiB KV budget.
            memory_budget: 8 * 1024 * 1024,
            kv_percent: 2,
            auto_flush_ms: 0,
            kv_ttl_sweep_ms: 0,
            sync_enabled: false,
            ..LiteConfig::default()
        },
    )
    .await
    .unwrap();

    // An oversized single write exceeding the 160 KiB KV budget must be refused immediately.
    let oversized = vec![b'z'; 200 * 1024];
    let oversized_err = db.kv_put("kv", "too_big", &oversized).await.unwrap_err();
    let oversized_msg = oversized_err.to_string();
    assert!(
        oversized_msg.contains("backpressure") && oversized_msg.contains("Emergency"),
        "unexpected error for oversized write: {oversized_msg}"
    );

    // Un-evictable write buffer already at Emergency must charge EngineId::Kv and reject writes.
    let payload = vec![b'x'; 2_048];
    let mut rejected = false;
    {
        let mut buf = db.kv_local.write_buf.lock().unwrap();
        for i in 0..90 {
            let key = kv_key("kv", format!("k{i:04}").as_bytes());
            buf.record_put(key, encode_value(0, &payload));
        }
    }
    if let Err(err) = db.kv_put("kv", "over_budget", &payload).await {
        let msg = err.to_string();
        assert!(
            msg.contains("backpressure") && msg.contains("Emergency"),
            "unexpected error: {msg}"
        );
        rejected = true;
    }
    assert!(rejected, "unflushed KV writes must reject at Emergency");
    assert!(
        db.governor().budget(EngineId::Kv).allocated() > 0,
        "EngineId::Kv must report live bytes"
    );
    assert_eq!(
        db.governor().engine_pressure(EngineId::Kv),
        PressureLevel::Emergency
    );

    #[cfg(feature = "sql")]
    {
        db.kv_flush().await.unwrap();
        assert_eq!(
            db.governor().engine_pressure(EngineId::Kv),
            PressureLevel::Normal
        );
        db.kv_put("kv", "after_flush", b"ok").await.unwrap();
    }

    db.shutdown().await;
}

#[cfg(feature = "sql")]
#[tokio::test]
async fn kv_default_budget_flushes_2000_x_1kib_without_emergency() {
    let storage = PagedbStorageMem::open_in_memory().await.unwrap();
    let db = NodeDbLite::open_with_config(
        storage,
        LiteConfig {
            auto_flush_ms: 0,
            kv_ttl_sweep_ms: 0,
            sync_enabled: false,
            ..LiteConfig::default()
        },
    )
    .await
    .unwrap();

    let payload = vec![b'k'; 1_024];
    for i in 0..2_000 {
        db.kv_put("auto", &format!("k{i:04}"), &payload)
            .await
            .expect("auto byte-threshold flush must prevent Emergency on 2000 x 1 KiB puts");
    }
    assert!(
        db.kv_local.write_buf_bytes() <= db.kv_local.kv_budget_bytes(),
        "write buffer must stay within KV budget via early flush"
    );
    db.kv_flush().await.unwrap();
    assert_eq!(
        db.kv_get("auto", "k1999").await.unwrap().as_deref(),
        Some(payload.as_slice())
    );
    db.shutdown().await;
}

#[tokio::test]
async fn kv_cache_evicts_by_byte_budget_without_blocking_writes() {
    let storage = PagedbStorageMem::open_in_memory().await.unwrap();
    let db = NodeDbLite::open_with_config(
        storage,
        LiteConfig {
            auto_flush_ms: 0,
            kv_ttl_sweep_ms: 0,
            sync_enabled: false,
            ..LiteConfig::default()
        },
    )
    .await
    .unwrap();

    let value = encode_value(0, &vec![b'a'; 4_096]);
    for i in 0..600 {
        db.storage
            .put(
                Namespace::Kv,
                &kv_key("cache", format!("k{i:04}").as_bytes()),
                &value,
            )
            .await
            .unwrap();
    }
    for i in 0..600 {
        assert!(
            db.kv_get("cache", &format!("k{i:04}"))
                .await
                .unwrap()
                .is_some()
        );
    }
    assert!(
        db.kv_local.cache_bytes() <= db.kv_local.cache_byte_limit(),
        "read cache must self-bound within byte limit"
    );
    db.kv_put("cache", "new_key", b"still_writable")
        .await
        .unwrap();
    db.shutdown().await;
}

#[tokio::test]
async fn pagedb_open_config_opens_in_memory_with_custom_buffer_pool() {
    let storage = PagedbStorageMem::open_in_memory_with_config(PagedbOpenConfig {
        secure_delete: false,
        buffer_pool_pages: 64,
    })
    .await
    .unwrap();
    let db = NodeDbLite::open_with_config(
        storage,
        LiteConfig {
            auto_flush_ms: 0,
            kv_ttl_sweep_ms: 0,
            sync_enabled: false,
            ..LiteConfig::default()
        },
    )
    .await
    .unwrap();
    db.kv_put("kv", "k", b"v").await.unwrap();
    assert_eq!(
        db.kv_get("kv", "k").await.unwrap().as_deref(),
        Some(b"v".as_slice())
    );
    db.shutdown().await;
}

#[cfg(not(target_arch = "wasm32"))]
#[tokio::test]
async fn native_open_with_config_custom_buffer_pool() {
    let dir = tempfile::tempdir().unwrap();
    let storage = crate::storage::pagedb_storage::PagedbStorageDefault::open_with_config(
        dir.path().join("pool.pagedb"),
        crate::storage::encryption::Encryption::Plaintext,
        crate::storage::corruption::CorruptionPolicy::FailClosed,
        PagedbOpenConfig {
            secure_delete: false,
            buffer_pool_pages: 64,
        },
    )
    .await
    .unwrap();
    let db = NodeDbLite::open_with_config(
        storage,
        LiteConfig {
            auto_flush_ms: 0,
            kv_ttl_sweep_ms: 0,
            sync_enabled: false,
            ..LiteConfig::default()
        },
    )
    .await
    .unwrap();
    db.kv_put("kv", "k", b"v").await.unwrap();
    assert_eq!(
        db.kv_get("kv", "k").await.unwrap().as_deref(),
        Some(b"v".as_slice())
    );
    db.shutdown().await;
}

#[tokio::test]
async fn kv_compact_expired_batch_is_bounded_and_collection_scoped() {
    let storage = PagedbStorageMem::open_in_memory().await.unwrap();
    let db = NodeDbLite::open_with_config(
        storage,
        LiteConfig {
            auto_flush_ms: 0,
            kv_ttl_sweep_ms: 0,
            sync_enabled: false,
            ..LiteConfig::default()
        },
    )
    .await
    .unwrap();

    let expired = encode_value(1, b"old");
    let live = encode_value(0, b"keep");
    for i in 0..25 {
        db.storage
            .put(
                Namespace::Kv,
                &kv_key("c1", format!("e{i:03}").as_bytes()),
                &expired,
            )
            .await
            .unwrap();
    }
    db.storage
        .put(Namespace::Kv, &kv_key("c1", b"live"), &live)
        .await
        .unwrap();
    db.storage
        .put(Namespace::Kv, &kv_key("c2", b"other_expired"), &expired)
        .await
        .unwrap();

    let mut total = 0usize;
    let mut cursor: Option<Vec<u8>> = None;
    let mut steps = 0usize;
    loop {
        let (removed, next) = db
            .kv_compact_expired_batch("c1", cursor.as_deref(), 5)
            .await
            .unwrap();
        total += removed;
        steps += 1;
        if let Some(ref next_key) = next {
            if let Some(ref prev) = cursor {
                assert!(next_key > prev, "cursor must advance strictly");
            }
            cursor = next;
        } else {
            break;
        }
    }
    assert_eq!(total, 25);
    assert!(steps >= 5, "batch_size=5 must iterate in multiple batches");
    assert_eq!(
        db.kv_get("c1", "live").await.unwrap().as_deref(),
        Some(b"keep".as_slice())
    );
    assert!(
        db.storage
            .get(Namespace::Kv, &kv_key("c2", b"other_expired"))
            .await
            .unwrap()
            .is_some(),
        "c2 expired entry must remain untouched"
    );
    db.shutdown().await;
}

#[cfg(not(target_arch = "wasm32"))]
#[tokio::test]
async fn kv_ttl_sweep_disabled_at_zero_and_removes_expired_when_enabled() {
    let storage = PagedbStorageMem::open_in_memory().await.unwrap();
    let db = NodeDbLite::open_with_config(
        storage,
        LiteConfig {
            auto_flush_ms: 0,
            kv_ttl_sweep_ms: 0,
            sync_enabled: false,
            ..LiteConfig::default()
        },
    )
    .await
    .unwrap();
    assert!(!db.start_kv_ttl_sweep(0));
    db.shutdown().await;

    let storage = PagedbStorageMem::open_in_memory().await.unwrap();
    let db = NodeDbLite::open_with_config(
        storage,
        LiteConfig {
            auto_flush_ms: 0,
            kv_ttl_sweep_ms: 50,
            sync_enabled: false,
            ..LiteConfig::default()
        },
    )
    .await
    .unwrap();

    let expired_key = kv_key("sweep", b"gone");
    let live_key = kv_key("sweep", b"stay");
    db.storage
        .put(Namespace::Kv, &expired_key, &encode_value(1, b"old"))
        .await
        .unwrap();
    db.storage
        .put(Namespace::Kv, &live_key, &encode_value(0, b"keep"))
        .await
        .unwrap();

    tokio::time::sleep(std::time::Duration::from_millis(250)).await;
    assert!(
        db.storage
            .get(Namespace::Kv, &expired_key)
            .await
            .unwrap()
            .is_none(),
        "background TTL sweep must remove expired rows"
    );
    assert!(
        db.storage
            .get(Namespace::Kv, &live_key)
            .await
            .unwrap()
            .is_some(),
        "background TTL sweep must keep live rows"
    );
    db.shutdown().await;
}
