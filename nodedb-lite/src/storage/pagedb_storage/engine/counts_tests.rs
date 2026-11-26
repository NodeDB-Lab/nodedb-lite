// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use pagedb::{Db, RealmId, vfs::memory::MemVfs};

use super::*;
use crate::storage::engine::{StorageEngine, WriteOp};
use crate::storage::pagedb_storage::types::lite_open_options;

async fn open(vfs: MemVfs) -> PagedbStorage<MemVfs> {
    let db = Db::open(
        vfs,
        [0; 32],
        4096,
        RealmId::new([0; 16]),
        lite_open_options(false),
    )
    .await
    .unwrap();
    PagedbStorage {
        db: Arc::new(db),
        #[cfg(not(target_arch = "wasm32"))]
        snapshot_descriptor: None,
    }
}

#[tokio::test]
async fn namespace_count_pages_binary_keys_without_crossing_namespace_bounds() {
    let storage = open(MemVfs::new()).await;
    for namespace in [Namespace::Meta, Namespace::Vector, Namespace::KvPushPending] {
        assert_eq!(storage.count(namespace).await.unwrap(), 0);
    }
    let mut keys = vec![vec![], vec![0], vec![0, 0]];
    for ordinal in 0..PAGE_SIZE * 2 {
        let key = format!("row:{ordinal:04}").into_bytes();
        keys.push(key.clone());
        let mut extension = key;
        extension.push(0);
        keys.push(extension);
    }
    keys.extend([
        "文😀".as_bytes().to_vec(),
        vec![255],
        vec![255, 0],
        vec![255, 255],
    ]);
    let ops: Vec<_> = [Namespace::Meta, Namespace::Vector, Namespace::KvPushPending]
        .into_iter()
        .flat_map(|ns| {
            keys.iter().map(move |key| WriteOp::Put {
                ns,
                key: key.clone(),
                value: b"payload".to_vec(),
            })
        })
        .collect();
    storage.batch_write(&ops).await.unwrap();
    let mut write = storage.db.begin_write().await.unwrap();
    write.put(&[26], b"following namespace").await.unwrap();
    write.commit().await.unwrap();

    for namespace in [Namespace::Meta, Namespace::Vector, Namespace::KvPushPending] {
        assert_eq!(storage.count(namespace).await.unwrap(), keys.len() as u64);
    }
    assert_eq!(storage.count(Namespace::Graph).await.unwrap(), 0);
}

#[tokio::test]
async fn namespace_count_keeps_one_snapshot_across_key_and_value_changes() {
    let storage = open(MemVfs::new()).await;
    let initial = PAGE_SIZE * 2 + 3;
    let ops: Vec<_> = (0..initial)
        .map(|ordinal| WriteOp::Put {
            ns: Namespace::Vector,
            key: ordinal.to_be_bytes().to_vec(),
            value: vec![42; 900],
        })
        .collect();
    storage.batch_write(&ops).await.unwrap();
    let old = storage.db.begin_read().await.unwrap();
    let mut changes: Vec<_> = (0usize..7)
        .map(|ordinal| WriteOp::Delete {
            ns: Namespace::Vector,
            key: ordinal.to_be_bytes().to_vec(),
        })
        .collect();
    changes.extend([
        WriteOp::Put {
            ns: Namespace::Vector,
            key: 20usize.to_be_bytes().to_vec(),
            value: vec![43; 32 * 1024],
        },
        WriteOp::Put {
            ns: Namespace::Vector,
            key: initial.to_be_bytes().to_vec(),
            value: vec![],
        },
        WriteOp::Delete {
            ns: Namespace::Vector,
            key: b"missing".to_vec(),
        },
    ]);
    storage.batch_write(&changes).await.unwrap();

    assert_eq!(
        count_snapshot(&old, Namespace::Vector).await.unwrap(),
        initial as u64
    );
    assert_eq!(
        storage.count(Namespace::Vector).await.unwrap(),
        (initial - 6) as u64
    );
}

#[tokio::test]
async fn namespace_count_leaves_overflow_values_out_of_the_cold_cache() {
    let vfs = MemVfs::new();
    let value = vec![42; 32 * 1024];
    {
        let storage = open(vfs.clone()).await;
        let ops: Vec<_> = [b"a", b"b", b"c"]
            .into_iter()
            .map(|key| WriteOp::Put {
                ns: Namespace::Vector,
                key: key.to_vec(),
                value: value.clone(),
            })
            .collect();
        storage.batch_write(&ops).await.unwrap();
    }
    let storage = open(vfs).await;
    let before = storage.db.stats().await.unwrap().buffer_pool_misses;
    assert_eq!(storage.count(Namespace::Vector).await.unwrap(), 3);
    let after_count = storage.db.stats().await.unwrap().buffer_pool_misses;
    assert!(
        after_count - before <= 1,
        "only the root leaf enters the cache"
    );
    assert_eq!(
        storage.get(Namespace::Vector, b"b").await.unwrap(),
        Some(value)
    );
    let after_value = storage.db.stats().await.unwrap().buffer_pool_misses;
    assert!(
        after_value > after_count,
        "fetching a value reads untouched overflow pages"
    );
}
