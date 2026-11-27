// SPDX-License-Identifier: Apache-2.0

//! Shared evidence snapshots for vector and spatial startup checks.

use nodedb_crs::CrsContext;
use nodedb_mem::ScopedMemory;
use nodedb_types::geometry::{Geometry, SridGeometry};
use nodedb_types::{DatabaseId, Namespace, TenantId};

use crate::engine::document::history::ops::versioned_put;
use crate::engine::fts::{
    FtsCollectionManager, checkpoint as text_checkpoint, manager::test_governor,
};
use crate::engine::spatial::{SpatialIndexManager, checkpoint as spatial_checkpoint};
use crate::storage::engine::{KvPair, StorageEngine, WriteOp};
use crate::{LiteConfig, NodeDbLite};

pub(super) const RETAINED_COLLECTION: &str = "retained";
pub(super) const RETAINED_FIELD: &str = "point";

const NAMESPACES: [Namespace; 8] = [
    Namespace::Meta,
    Namespace::Crdt,
    Namespace::LoroState,
    Namespace::DocumentHistory,
    Namespace::LatestVersion,
    Namespace::Vector,
    Namespace::Fts,
    Namespace::Spatial,
];

pub(super) fn config() -> LiteConfig {
    LiteConfig {
        auto_flush_ms: 0,
        sync_enabled: false,
        ..LiteConfig::default()
    }
}

pub(super) struct Corruption {
    pub description: &'static str,
    pub writes: Vec<WriteOp>,
}

pub(super) fn record(namespace: Namespace, key: impl Into<Vec<u8>>, value: Vec<u8>) -> WriteOp {
    WriteOp::Put {
        ns: namespace,
        key: key.into(),
        value,
    }
}

#[derive(Debug, PartialEq)]
pub(super) struct Snapshot {
    records: Vec<Vec<KvPair>>,
    spatial_segment: Option<Box<[u8]>>,
}

pub(super) async fn snapshot<S: StorageEngine>(storage: &S) -> Snapshot {
    let mut records = Vec::new();
    for namespace in NAMESPACES {
        let mut entries = storage.scan_prefix(namespace, b"").await.unwrap();
        entries.sort();
        records.push(entries);
    }
    let spatial_segment = match storage.as_spatial_segment_ext() {
        Some(segments) => segments
            .open_spatial_segment(RETAINED_COLLECTION, RETAINED_FIELD)
            .await
            .unwrap(),
        None => None,
    };
    Snapshot {
        records,
        spatial_segment,
    }
}

async fn seed_records<S: StorageEngine>(storage: &S) {
    for namespace in [Namespace::Meta, Namespace::Crdt, Namespace::LoroState] {
        storage
            .put(namespace, b"sentinel", b"saved bytes")
            .await
            .unwrap();
    }
    versioned_put(storage, "retained", "row", b"history bytes", 9, None, None)
        .await
        .unwrap();
    storage
        .put(Namespace::Vector, b"sparse:\xFF\x00", &[])
        .await
        .unwrap();
    let manager = FtsCollectionManager::new(test_governor());
    let (indices, ids, next) = manager.checkpoint_data();
    let (ops, segments) = text_checkpoint::serialize_fts(indices, ids, next).unwrap();
    text_checkpoint::write_serialized_fts(storage, ops, segments)
        .await
        .unwrap();

    let memory = ScopedMemory::new(
        test_governor(),
        DatabaseId::DEFAULT,
        TenantId::new(0),
        nodedb_mem::EngineId::Spatial,
    );
    let mut spatial = SpatialIndexManager::new(memory);
    spatial
        .index_document(
            RETAINED_COLLECTION,
            RETAINED_FIELD,
            "saved",
            &SridGeometry::wgs84(Geometry::point(1.0, 2.0)),
            &CrsContext::builtin_only(),
            1,
        )
        .unwrap();
    let (trees, documents, next) = spatial.checkpoint_data().unwrap();
    spatial_checkpoint::flush_spatial(storage, &trees, &documents, next)
        .await
        .unwrap();
    assert!(
        storage
            .scan_prefix(Namespace::Meta, b"collection:")
            .await
            .unwrap()
            .is_empty()
    );
}

pub(super) async fn assert_open_preserves_records<S: StorageEngine + Clone>(
    storage: &S,
    corruption: &Corruption,
    contexts: &[&str],
) -> Snapshot {
    seed_records(storage).await;
    storage.batch_write(&corruption.writes).await.unwrap();
    let before = snapshot(storage).await;
    if storage.as_spatial_segment_ext().is_some() {
        assert!(before.spatial_segment.is_some());
    }
    let error = NodeDbLite::open_with_config(storage.clone(), config())
        .await
        .err()
        .expect("invalid overlay records must fail before startup writes");
    let message = error.to_string();
    let lowercase = message.to_ascii_lowercase();
    assert!(
        contexts.iter().any(|context| lowercase.contains(context)),
        "{}: {message}",
        corruption.description
    );
    assert!(
        message.contains("export and rebuild"),
        "{}: {message}",
        corruption.description
    );
    assert_eq!(
        snapshot(storage).await,
        before,
        "{}",
        corruption.description
    );
    before
}
