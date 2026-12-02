// SPDX-License-Identifier: Apache-2.0

//! Outbound recovery rejects malformed records before startup writes.

use nodedb_types::{
    Namespace,
    sync::wire::{EngineKind, stream_id_for},
};
use std::sync::Arc;

use super::overlay_keys_support::config;
use crate::storage::engine::{KvPair, StorageEngine};
use crate::{Encryption, NodeDbLite, PagedbStorageDefault, PagedbStorageMem};

const NAMESPACES: [Namespace; 12] = [
    Namespace::Meta,
    Namespace::Crdt,
    Namespace::LoroState,
    Namespace::DocumentHistory,
    Namespace::LatestVersion,
    Namespace::Vector,
    Namespace::Fts,
    Namespace::Spatial,
    Namespace::VectorInsertPending,
    Namespace::VectorDeletePending,
    Namespace::FtsIndexPending,
    Namespace::FtsDeletePending,
];

struct InvalidRecord {
    description: &'static str,
    namespace: Namespace,
    key: Vec<u8>,
    value: Vec<u8>,
    context: &'static str,
    frontier: Option<(&'static str, u64)>,
    engine: EngineKind,
}

fn invalid_records() -> Vec<InvalidRecord> {
    let cases = [
        (
            "malformed insert payload",
            Namespace::VectorInsertPending,
            1_u64.to_be_bytes().to_vec(),
            vec![0xC1],
            "vector",
        ),
        (
            "malformed delete payload",
            Namespace::VectorDeletePending,
            1_u64.to_be_bytes().to_vec(),
            vec![0xC1],
            "vector",
        ),
        (
            "malformed pending key",
            Namespace::VectorInsertPending,
            b"invalid key".to_vec(),
            vec![0xC1],
            "vector",
        ),
        (
            "malformed batch high-water",
            Namespace::Meta,
            b"sync.vector_batch_id".to_vec(),
            vec![0; 7],
            "vector",
        ),
        (
            "exhausted batch high-water",
            Namespace::Meta,
            b"sync.vector_batch_id".to_vec(),
            u64::MAX.to_be_bytes().to_vec(),
            "vector",
        ),
        (
            "malformed stream frontier",
            Namespace::Meta,
            b"sync.stream_seq:0000000000000001".to_vec(),
            vec![0; 15],
            "stream",
        ),
        (
            "trailing stream frontier payload",
            Namespace::Meta,
            b"sync.stream_seq:0000000000000001".to_vec(),
            vec![0; 17],
            "stream",
        ),
        (
            "contradictory stream frontier",
            Namespace::Meta,
            b"sync.stream_seq:0000000000000001".to_vec(),
            [0_u64.to_be_bytes(), 1_u64.to_be_bytes()].concat(),
            "stream",
        ),
    ];
    let mut records: Vec<_> = cases
        .into_iter()
        .map(
            |(description, namespace, key, value, context)| InvalidRecord {
                description,
                namespace,
                key,
                value,
                context,
                frontier: None,
                engine: EngineKind::Vector,
            },
        )
        .collect();
    for (description, frontier) in [
        ("stamped pending record without frontier", None),
        (
            "stamped pending record ahead of frontier",
            Some(("queued", 1)),
        ),
        (
            "stamped pending record with another collection frontier",
            Some(("other", 2)),
        ),
    ] {
        records.push(InvalidRecord {
            description,
            namespace: Namespace::VectorDeletePending,
            key: 1_u64.to_be_bytes().to_vec(),
            value: pending_delete(2),
            context: "vector",
            frontier,
            engine: EngineKind::Vector,
        });
    }
    let fts_records: Vec<_> = records
        .iter()
        .filter(|record| record.context == "vector")
        .map(|record| InvalidRecord {
            description: record.description,
            namespace: match record.namespace {
                Namespace::VectorInsertPending => Namespace::FtsIndexPending,
                Namespace::VectorDeletePending => Namespace::FtsDeletePending,
                other => other,
            },
            key: if record.key == b"sync.vector_batch_id" {
                b"sync.fts_batch_id".to_vec()
            } else {
                record.key.clone()
            },
            value: if record.frontier.is_some()
                || record.description == "stamped pending record without frontier"
            {
                zerompk::to_msgpack_vec(&crate::sync::outbound::fts::PendingFtsDelete {
                    batch_id: 1,
                    collection: "queued".into(),
                    doc_id: "row".into(),
                    seq: 2,
                })
                .unwrap()
            } else {
                record.value.clone()
            },
            context: "fts",
            frontier: record.frontier,
            engine: EngineKind::Fts,
        })
        .collect();
    records.extend(fts_records);
    records
}

fn pending_delete(seq: u64) -> Vec<u8> {
    zerompk::to_msgpack_vec(&crate::sync::outbound::PendingVectorDelete {
        batch_id: 1,
        collection: "queued".into(),
        id: "row".into(),
        field_name: String::new(),
        seq,
    })
    .unwrap()
}

async fn snapshot<S: StorageEngine>(storage: &S) -> Vec<Vec<KvPair>> {
    let mut records = Vec::new();
    for namespace in NAMESPACES {
        let mut entries = storage.scan_prefix(namespace, b"").await.unwrap();
        entries.sort();
        records.push(entries);
    }
    records
}

async fn assert_preserved<S: StorageEngine + Clone>(
    storage: &S,
    invalid: &InvalidRecord,
    sync_enabled: bool,
) -> Vec<Vec<KvPair>> {
    for namespace in [Namespace::Meta, Namespace::Crdt, Namespace::LoroState] {
        storage
            .put(namespace, b"sentinel", b"saved bytes")
            .await
            .unwrap();
    }
    storage
        .put(invalid.namespace, &invalid.key, &invalid.value)
        .await
        .unwrap();
    if let Some((collection, assigned)) = invalid.frontier {
        let tracker = crate::sync::stream_seq::StreamSeqTracker::load(Arc::new(storage.clone()))
            .await
            .unwrap();
        tracker
            .record_ack(stream_id_for(invalid.engine, collection), assigned)
            .await
            .unwrap();
    }
    let before = snapshot(storage).await;
    let mut config = config();
    config.sync_enabled = sync_enabled;
    let error = NodeDbLite::open_with_config(storage.clone(), config)
        .await
        .err()
        .expect("invalid outbound records must reject startup");
    assert!(
        error
            .to_string()
            .to_ascii_lowercase()
            .contains(invalid.context),
        "{}: {error}",
        invalid.description
    );
    assert_eq!(snapshot(storage).await, before, "{}", invalid.description);
    before
}

#[tokio::test]
async fn invalid_outbound_records_preserve_namespaces_on_memory_open() {
    for sync_enabled in [false, true] {
        for invalid in invalid_records() {
            let storage = PagedbStorageMem::open_in_memory().await.unwrap();
            assert_preserved(&storage, &invalid, sync_enabled).await;
        }
    }
}

#[tokio::test]
async fn invalid_outbound_records_preserve_namespaces_after_disk_reopen() {
    for sync_enabled in [false, true] {
        for invalid in invalid_records() {
            let directory = tempfile::tempdir().unwrap();
            let storage = PagedbStorageDefault::open(directory.path(), Encryption::Plaintext)
                .await
                .unwrap();
            let before = assert_preserved(&storage, &invalid, sync_enabled).await;
            drop(storage);

            let storage = PagedbStorageDefault::open(directory.path(), Encryption::Plaintext)
                .await
                .unwrap();
            assert_eq!(snapshot(&storage).await, before, "{}", invalid.description);
        }
    }
}

#[tokio::test]
async fn valid_pending_frontiers_allow_native_open() {
    for (seq, assigned, acked) in [(0, 0, 0), (2, 2, 2), (2, 4, 0)] {
        let storage = PagedbStorageMem::open_in_memory().await.unwrap();
        let stream_id = stream_id_for(EngineKind::Vector, "queued");
        let tracker = crate::sync::stream_seq::StreamSeqTracker::load(Arc::new(storage.clone()))
            .await
            .unwrap();
        for _ in 0..assigned {
            tracker.next_seq(stream_id).await.unwrap();
        }
        if acked != 0 {
            tracker.record_ack(stream_id, acked).await.unwrap();
        }
        let pending = pending_delete(seq);
        storage
            .put(
                Namespace::VectorDeletePending,
                &1_u64.to_be_bytes(),
                &pending,
            )
            .await
            .unwrap();
        let db = NodeDbLite::open_with_config(storage.clone(), config())
            .await
            .unwrap();
        assert_eq!(
            storage
                .get(Namespace::VectorDeletePending, &1_u64.to_be_bytes())
                .await
                .unwrap(),
            Some(pending)
        );
        db.shutdown().await;
    }
}
