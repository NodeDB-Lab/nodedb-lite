// SPDX-License-Identifier: Apache-2.0

//! Vector identity errors preserve saved evidence before identity creation.

use nodedb_client::NodeDb;
use nodedb_types::Namespace;

use super::overlay_keys_support::{
    Corruption, assert_open_preserves_records, config, record, snapshot,
};
use crate::engine::vector::VectorIndexKey;
use crate::nodedb::core::types::{META_HNSW_COLLECTIONS, VECTOR_SPANS_KEY};
use crate::storage::checksum;
use crate::{Encryption, NodeDbLite, PagedbStorageDefault, PagedbStorageMem};

fn corruptions() -> Vec<Corruption> {
    let identity = VectorIndexKey::new("orphan", "embedding");
    let name = identity.storage_name().unwrap();
    let mut trailing_label = identity.checkpoint_key().unwrap();
    trailing_label.extend_from_slice(b"00");
    let mut trailing_catalog = zerompk::to_msgpack_vec(&Vec::<VectorIndexKey>::new()).unwrap();
    trailing_catalog.push(0);
    let mut trailing_spans = vec![0x90];
    trailing_spans.push(0);

    let cases = [
        (
            "colon-delimited graph identity",
            Namespace::Vector,
            b"hnsw:orphan:embedding".to_vec(),
            b"saved graph bytes".to_vec(),
        ),
        (
            "colon-delimited sidecar identity",
            Namespace::Vector,
            b"sidecar:orphan:embedding".to_vec(),
            b"saved sidecar bytes".to_vec(),
        ),
        (
            "unbounded vector row identity",
            Namespace::Vector,
            b"v:orphan:embedding:row".to_vec(),
            vec![0, 0, 128, 63],
        ),
        (
            "bounded row with flattened identity",
            Namespace::Vector,
            b"vr:00000003a:bx".to_vec(),
            vec![0, 0, 128, 63],
        ),
        (
            "trailing canonical graph identity",
            Namespace::Vector,
            trailing_label,
            b"saved graph bytes".to_vec(),
        ),
        (
            "malformed vector configuration",
            Namespace::Vector,
            format!("vc:{name}").into_bytes(),
            checksum::wrap(&[0xC1]),
        ),
        (
            "flattened checkpoint catalog",
            Namespace::Meta,
            META_HNSW_COLLECTIONS.to_vec(),
            zerompk::to_msgpack_vec(&vec!["orphan:embedding"]).unwrap(),
        ),
        (
            "malformed checkpoint catalog",
            Namespace::Meta,
            META_HNSW_COLLECTIONS.to_vec(),
            vec![0xC1],
        ),
        (
            "trailing checkpoint catalog payload",
            Namespace::Meta,
            META_HNSW_COLLECTIONS.to_vec(),
            trailing_catalog,
        ),
        (
            "malformed node bindings",
            Namespace::Vector,
            b"hnsw_id_map".to_vec(),
            checksum::wrap(&[0xC1]),
        ),
        (
            "malformed node intervals",
            Namespace::Vector,
            VECTOR_SPANS_KEY.to_vec(),
            checksum::wrap(&[0xC1]),
        ),
        (
            "trailing node interval payload",
            Namespace::Vector,
            VECTOR_SPANS_KEY.to_vec(),
            checksum::wrap(&trailing_spans),
        ),
    ];
    cases
        .into_iter()
        .map(|(description, namespace, key, value)| Corruption {
            description,
            writes: vec![record(namespace, key, value)],
        })
        .collect()
}

#[tokio::test]
async fn invalid_vector_records_preserve_all_namespaces_on_memory_open() {
    for corruption in corruptions() {
        let storage = PagedbStorageMem::open_in_memory().await.unwrap();
        assert_open_preserves_records(&storage, &corruption, &["vector", "hnsw"]).await;
    }
}

#[tokio::test]
async fn invalid_vector_records_preserve_all_namespaces_after_disk_reopen() {
    for corruption in corruptions() {
        let directory = tempfile::tempdir().unwrap();
        let storage = PagedbStorageDefault::open(directory.path(), Encryption::Plaintext)
            .await
            .unwrap();
        let before =
            assert_open_preserves_records(&storage, &corruption, &["vector", "hnsw"]).await;
        drop(storage);

        let reopened = PagedbStorageDefault::open(directory.path(), Encryption::Plaintext)
            .await
            .unwrap();
        assert_eq!(
            snapshot(&reopened).await,
            before,
            "{}",
            corruption.description
        );
    }
}

#[tokio::test]
async fn empty_overlay_namespaces_allow_open() {
    let storage = PagedbStorageMem::open_in_memory().await.unwrap();
    let db = NodeDbLite::open_with_config(storage, config())
        .await
        .unwrap();
    assert!(
        db.vector_search("absent", &[1.0, 0.0], 10, None, None)
            .await
            .unwrap()
            .is_empty()
    );
    assert!(
        db.spatial_search_bbox(
            "absent",
            "point",
            &nodedb_types::BoundingBox::new(-180.0, -90.0, 180.0, 90.0),
        )
        .is_empty()
    );
    db.shutdown().await;
}

#[tokio::test]
async fn canonical_vector_colon_pairs_restore_distinct_document_ids() {
    let storage = PagedbStorageMem::open_in_memory().await.unwrap();
    let db = NodeDbLite::open_with_config(storage.clone(), config())
        .await
        .unwrap();
    db.vector_insert_field("a", "b", "first", &[1.0, 0.0], None)
        .await
        .unwrap();
    db.vector_insert("a:b", "second", &[0.0, 1.0], None)
        .await
        .unwrap();
    db.flush().await.unwrap();
    db.shutdown().await;
    drop(db);

    let db = NodeDbLite::open_with_config(storage, config())
        .await
        .unwrap();
    let first: Vec<_> = db
        .vector_search_field("a", "b", &[1.0, 0.0], 10, None)
        .await
        .unwrap()
        .into_iter()
        .map(|hit| hit.id)
        .collect();
    let second: Vec<_> = db
        .vector_search("a:b", &[0.0, 1.0], 10, None, None)
        .await
        .unwrap()
        .into_iter()
        .map(|hit| hit.id)
        .collect();
    assert_eq!(first, ["first"]);
    assert_eq!(second, ["second"]);
    db.shutdown().await;
}
