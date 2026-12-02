// SPDX-License-Identifier: Apache-2.0

use std::sync::{Arc, atomic::Ordering};

use nodedb_crs::CrsContext;
use nodedb_mem::{EngineId, EngineLimits, GovernorConfig, MemoryGovernor, ScopedMemory};
use nodedb_types::geometry::{Geometry, Srid, SridGeometry};
use nodedb_types::{BoundingBox, DatabaseId, Namespace, TenantId};

use super::*;
use crate::PagedbStorageMem;
use crate::engine::spatial::{SpatialIndexManager, identity};
use crate::storage::engine::{StorageEngine, WriteOp};

#[path = "checkpoint_test_storage.rs"]
mod test_storage;
use test_storage::KvOnly;

fn memory() -> ScopedMemory {
    let per_engine = usize::MAX / EngineId::ALL.len();
    ScopedMemory::new(
        Arc::new(
            MemoryGovernor::new(GovernorConfig {
                global_ceiling: per_engine * EngineId::ALL.len(),
                engine_limits: EngineLimits::uniform(per_engine),
            })
            .unwrap(),
        ),
        DatabaseId::DEFAULT,
        TenantId::new(0),
        EngineId::Spatial,
    )
}

fn point(manager: &mut SpatialIndexManager, collection: &str, field: &str, id: &str, x: f64) {
    manager
        .index_document(
            collection,
            field,
            id,
            &SridGeometry::wgs84(Geometry::point(x, 1.0)),
            &CrsContext::builtin_only(),
            tick(),
        )
        .unwrap();
}

/// A fresh system-time ordinal for one test write.
fn tick() -> i64 {
    crate::runtime::next_system_ordinal(
        crate::engine::fts::ordinal_admission::OrdinalAdmission::for_tests(),
    )
}

async fn flush<S: StorageEngine>(storage: &S, manager: &SpatialIndexManager) {
    let (trees, documents, next) = manager.checkpoint_data().unwrap();
    flush_spatial(storage, &trees, &documents, next)
        .await
        .unwrap();
}

async fn restored<S: StorageEngine>(storage: &S) -> SpatialIndexManager {
    let memory = memory();
    let checkpoint = restore_spatial(storage, &memory).await.unwrap();
    assert!(checkpoint.checkpoint_present);
    SpatialIndexManager::from_restored(checkpoint, memory)
}

async fn identity_roundtrip<S: StorageEngine>(storage: &S) {
    let mut source = SpatialIndexManager::new(memory());
    let pairs = [
        ("a", "b:c"),
        ("a:b", "c"),
        ("a/b", "c"),
        ("a", "b/c"),
        ("空\0/", ":\0"),
        ("", ""),
    ];
    for (position, (collection, field)) in pairs.iter().enumerate() {
        point(
            &mut source,
            collection,
            field,
            "same",
            10.0 * position as f64,
        );
    }
    let cut = tick();
    point(&mut source, "a", "b:c", "same", 99.0);
    let projected = SridGeometry::new(
        Srid::new(32650).unwrap(),
        Geometry::point(500_000.0, 4_000_000.0),
    );
    source
        .index_document(
            "projected",
            "loc",
            "p",
            &projected,
            &CrsContext::builtin_only(),
            tick(),
        )
        .unwrap();
    flush(storage, &source).await;
    let manager = restored(storage).await;
    assert_eq!(manager.collection_count(), pairs.len() + 1);
    for (position, (collection, field)) in pairs.iter().enumerate() {
        let x = if position == 0 {
            99.0
        } else {
            10.0 * position as f64
        };
        let found = manager.search(
            collection,
            field,
            &BoundingBox::new(x - 0.1, 0.0, x + 0.1, 2.0),
        );
        assert_eq!(found.len(), 1, "{collection:?}/{field:?}");
        assert_eq!(manager.doc_id_for_entry(found[0].id), Some("same"));
    }
    assert_eq!(
        manager.search_at("a", "b:c", &BoundingBox::new(-1.0, 0.0, 1.0, 2.0), cut),
        vec!["same"]
    );
    assert_eq!(manager.ended_len("a", "b:c"), 1);
    assert!(
        manager
            .check_srid("projected", "loc", Srid::new(32650).unwrap())
            .is_ok()
    );
    assert!(manager.check_srid("projected", "loc", Srid::WGS84).is_err());
}

#[tokio::test]
async fn kv_checkpoint_retains_exact_owners_srids_and_history() {
    let storage = KvOnly::new().await;
    identity_roundtrip(&storage).await;
    assert_eq!(storage.batches.load(Ordering::Relaxed), 1);
}

#[tokio::test]
async fn native_checkpoint_retains_exact_owners_srids_and_history() {
    let storage = PagedbStorageMem::open_in_memory().await.unwrap();
    identity_roundtrip(&storage).await;
}

#[tokio::test]
async fn inline_pointer_ignores_an_older_native_object() {
    let native = PagedbStorageMem::open_in_memory().await.unwrap();
    let mut source = SpatialIndexManager::new(memory());
    point(&mut source, "c", "f", "old", 1.0);
    flush(&native, &source).await;
    let fallback = KvOnly {
        inner: native.clone(),
        ..KvOnly::new().await
    };
    let mut replacement = SpatialIndexManager::new(memory());
    point(&mut replacement, "c", "f", "new", 50.0);
    flush(&fallback, &replacement).await;
    let manager = restored(&native).await;
    assert!(
        manager
            .search("c", "f", &BoundingBox::new(0.0, 0.0, 2.0, 2.0))
            .is_empty()
    );
    let hits = manager.search("c", "f", &BoundingBox::new(49.0, 0.0, 51.0, 2.0));
    assert_eq!(hits.len(), 1);
    assert_eq!(manager.doc_id_for_entry(hits[0].id), Some("new"));
    let empty = SpatialIndexManager::new(memory());
    flush(&native, &empty).await;
    assert!(restored(&native).await.is_empty());
}

#[tokio::test]
async fn rejected_fallback_batch_preserves_the_complete_previous_checkpoint() {
    let storage = KvOnly::new().await;
    let mut source = SpatialIndexManager::new(memory());
    point(&mut source, "c", "f", "old", 1.0);
    flush(&storage, &source).await;
    let before = storage
        .inner
        .scan_prefix(Namespace::Spatial, b"")
        .await
        .unwrap();
    point(&mut source, "c", "f", "new", 2.0);
    let (trees, documents, next) = source.checkpoint_data().unwrap();
    storage.fail.store(true, Ordering::Relaxed);
    assert!(
        flush_spatial(&storage, &trees, &documents, next)
            .await
            .is_err()
    );
    assert_eq!(
        storage
            .inner
            .scan_prefix(Namespace::Spatial, b"")
            .await
            .unwrap(),
        before
    );
    let manager = restored(&storage).await;
    assert_eq!(manager.total_entries(), 1);
}

#[tokio::test]
async fn bounded_key_walk_checks_orphan_records_beyond_multiple_pages() {
    let storage = KvOnly::new().await;
    flush(&storage, &SpatialIndexManager::new(memory())).await;
    let empty: Vec<(String, u64)> = Vec::new();
    let value = zerompk::to_msgpack_vec(&empty).unwrap();
    let mut writes = Vec::new();
    for index in 0..270 {
        writes.push(WriteOp::Put {
            ns: Namespace::Spatial,
            key: identity::docmap_key(&format!("c{index:04}"), "f").unwrap(),
            value: value.clone(),
        });
    }
    writes.push(WriteOp::Put {
        ns: Namespace::Spatial,
        key: vec![0xFF],
        value: Vec::new(),
    });
    storage.inner.batch_write(&writes).await.unwrap();
    assert!(restore_spatial(&storage, &memory()).await.is_err());
    assert!(storage.pages.load(Ordering::Relaxed) >= 3);
}

#[tokio::test]
async fn malformed_archives_and_representation_payloads_preserve_records() {
    let storage = KvOnly::new().await;
    let tree_key = identity::tree_key("c", "f").unwrap();
    let catalog = zerompk::to_msgpack_vec(&vec![("c", "f")]).unwrap();
    storage
        .inner
        .put(Namespace::Spatial, identity::CATALOG_KEY, &catalog)
        .await
        .unwrap();
    storage
        .inner
        .put(
            Namespace::Spatial,
            identity::NEXT_ID_KEY,
            &zerompk::to_msgpack_vec(&1u64).unwrap(),
        )
        .await
        .unwrap();
    storage
        .inner
        .put(
            Namespace::Spatial,
            &identity::docmap_key("c", "f").unwrap(),
            &zerompk::to_msgpack_vec(&Vec::<(String, u64)>::new()).unwrap(),
        )
        .await
        .unwrap();
    let mut trailing = zerompk::to_msgpack_vec(&(0u8, Vec::<u8>::new())).unwrap();
    trailing.push(0);
    for value in [
        trailing,
        zerompk::to_msgpack_vec(&(0u8, vec![1u8])).unwrap(),
        zerompk::to_msgpack_vec(&(1u8, crate::storage::checksum::wrap(b"invalid archive")))
            .unwrap(),
    ] {
        storage
            .inner
            .put(Namespace::Spatial, &tree_key, &value)
            .await
            .unwrap();
        let before = storage
            .inner
            .scan_prefix(Namespace::Spatial, b"")
            .await
            .unwrap();
        assert!(restore_spatial(&storage, &memory()).await.is_err());
        assert_eq!(
            storage
                .inner
                .scan_prefix(Namespace::Spatial, b"")
                .await
                .unwrap(),
            before
        );
    }
}
