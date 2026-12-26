// SPDX-License-Identifier: Apache-2.0

//! Regression tests for `health()` reporting storage write errors and full outbound queues.

use super::*;
use crate::PagedbStorageMem;
use crate::config::LiteConfig;

#[tokio::test]
async fn health_reports_degraded_when_outbound_queue_is_full() {
    let storage = PagedbStorageMem::open_in_memory().await.unwrap();
    let db = NodeDbLite::open_with_config(
        storage,
        LiteConfig {
            outbound_queue_cap: 2,
            ..LiteConfig::default()
        },
    )
    .await
    .unwrap();
    db.kv_put("kvprobe", "k1", b"v1").await.unwrap();
    db.kv_put("kvprobe", "k2", b"v2").await.unwrap();
    assert!(db.kv_put("kvprobe", "k3", b"v3").await.is_err());

    let health = db.health();
    assert_eq!(health.status, OverallStatus::Degraded);
    assert!(
        health
            .engines
            .outbound_full_queues
            .contains(&"kv".to_owned())
    );
}

#[tokio::test]
async fn health_reports_unhealthy_on_storage_write_error_and_clears_on_success() {
    let storage = PagedbStorageMem::open_in_memory().await.unwrap();
    let db = NodeDbLite::open(storage).await.unwrap();
    assert_eq!(db.health().status, OverallStatus::Healthy);
    assert!(db.health().storage.accessible);

    let _ = db
        .storage()
        .record_write_result::<()>(Err(crate::error::LiteError::Storage {
            detail: "No space left on device (os error 28)".into(),
        }));
    let unhealthy = db.health();
    assert_eq!(unhealthy.status, OverallStatus::Unhealthy);
    assert!(!unhealthy.storage.accessible);
    assert!(
        unhealthy
            .storage
            .last_write_error
            .as_deref()
            .is_some_and(|e| e.contains("No space left on device"))
    );

    let _ = db.storage().record_write_result(Ok(()));
    let recovered = db.health();
    assert_eq!(recovered.status, OverallStatus::Healthy);
    assert!(recovered.storage.accessible);
    assert!(recovered.storage.last_write_error.is_none());
}
