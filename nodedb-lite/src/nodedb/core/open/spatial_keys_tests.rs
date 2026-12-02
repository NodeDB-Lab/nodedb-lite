// SPDX-License-Identifier: Apache-2.0

//! Spatial checkpoint errors preserve saved records and native tree bytes.

use nodedb_client::NodeDb;
use nodedb_types::geometry::{Geometry, SridGeometry};
use nodedb_types::{BoundingBox, Namespace, Value, document::Document};

use super::overlay_keys_support::{
    Corruption, assert_open_preserves_records, config, record, snapshot,
};
use crate::engine::spatial::{checkpoint, identity};
use crate::{Encryption, NodeDbLite, PagedbStorageDefault, PagedbStorageMem};

fn corruptions() -> Vec<Corruption> {
    let mut truncated = identity::docmap_key("orphan", "point").unwrap();
    truncated.pop();
    let mut trailing_key = identity::tree_key("orphan", "point").unwrap();
    trailing_key.extend_from_slice(b"00");
    let mut trailing_catalog = zerompk::to_msgpack_vec(&Vec::<(String, String)>::new()).unwrap();
    trailing_catalog.push(0);
    let duplicate_documents = vec![("same".to_owned(), 3_u64), ("same".to_owned(), 4_u64)];
    let duplicate_entries = vec![("one".to_owned(), 3_u64), ("two".to_owned(), 3_u64)];

    let cases = [
        (
            "colon-delimited document map",
            b"spatial:orphan:point:docmap".to_vec(),
            zerompk::to_msgpack_vec(&Vec::<(String, u64)>::new()).unwrap(),
        ),
        (
            "colon-delimited tree key",
            b"spatial:orphan:point:rtree".to_vec(),
            b"saved tree bytes".to_vec(),
        ),
        ("truncated canonical identity", truncated, vec![0x90]),
        ("trailing canonical identity", trailing_key, vec![0x90]),
        (
            "malformed spatial catalog",
            identity::CATALOG_KEY.to_vec(),
            vec![0xC1],
        ),
        (
            "trailing spatial catalog payload",
            identity::CATALOG_KEY.to_vec(),
            trailing_catalog,
        ),
        (
            "unassigned spatial entry counter",
            identity::NEXT_ID_KEY.to_vec(),
            zerompk::to_msgpack_vec(&0_u64).unwrap(),
        ),
        (
            "duplicate document identities",
            identity::docmap_key("orphan", "point").unwrap(),
            zerompk::to_msgpack_vec(&duplicate_documents).unwrap(),
        ),
        (
            "duplicate spatial entry identities",
            identity::docmap_key("orphan", "point").unwrap(),
            zerompk::to_msgpack_vec(&duplicate_entries).unwrap(),
        ),
        (
            "unknown tree representation",
            identity::tree_key("orphan", "point").unwrap(),
            zerompk::to_msgpack_vec(&(2_u8, Vec::<u8>::new())).unwrap(),
        ),
        (
            "native representation with inline payload",
            identity::tree_key("orphan", "point").unwrap(),
            zerompk::to_msgpack_vec(&(0_u8, vec![1_u8])).unwrap(),
        ),
        (
            "invalid inline tree envelope",
            identity::tree_key("orphan", "point").unwrap(),
            zerompk::to_msgpack_vec(&(1_u8, vec![1_u8])).unwrap(),
        ),
    ];
    let mut cases: Vec<_> = cases
        .into_iter()
        .map(|(description, key, value)| Corruption {
            description,
            writes: vec![record(Namespace::Spatial, key, value)],
        })
        .collect();
    cases.push(Corruption {
        description: "listed native tree without its segment",
        writes: vec![
            record(
                Namespace::Spatial,
                identity::CATALOG_KEY,
                zerompk::to_msgpack_vec(&vec![("missing".to_owned(), "point".to_owned())]).unwrap(),
            ),
            record(
                Namespace::Spatial,
                identity::docmap_key("missing", "point").unwrap(),
                zerompk::to_msgpack_vec(&Vec::<(String, u64)>::new()).unwrap(),
            ),
            record(
                Namespace::Spatial,
                identity::tree_key("missing", "point").unwrap(),
                zerompk::to_msgpack_vec(&(0_u8, Vec::<u8>::new())).unwrap(),
            ),
        ],
    });
    cases
}

#[tokio::test]
async fn invalid_spatial_records_preserve_all_namespaces_on_memory_open() {
    for corruption in corruptions() {
        let storage = PagedbStorageMem::open_in_memory().await.unwrap();
        assert_open_preserves_records(&storage, &corruption, &["spatial"]).await;
    }
}

#[tokio::test]
async fn invalid_spatial_records_preserve_all_namespaces_after_disk_reopen() {
    for corruption in corruptions() {
        let directory = tempfile::tempdir().unwrap();
        let storage = PagedbStorageDefault::open(directory.path(), Encryption::Plaintext)
            .await
            .unwrap();
        let before = assert_open_preserves_records(&storage, &corruption, &["spatial"]).await;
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
async fn canonical_spatial_slash_pairs_restore_distinct_entries() {
    let storage = PagedbStorageMem::open_in_memory().await.unwrap();
    let db = NodeDbLite::open_with_config(storage.clone(), config())
        .await
        .unwrap();
    let pairs = [("a/b", "c", 10.0), ("a", "b/c", -10.0)];
    let mut expected = Vec::new();
    for (collection, field, coordinate) in pairs {
        db.spatial_insert(
            collection,
            field,
            "row",
            &SridGeometry::wgs84(Geometry::point(coordinate, coordinate)),
        )
        .await
        .unwrap();
        let bounds = BoundingBox::new(
            coordinate - 1.0,
            coordinate - 1.0,
            coordinate + 1.0,
            coordinate + 1.0,
        );
        let ids: Vec<_> = db
            .spatial_search_bbox(collection, field, &bounds)
            .into_iter()
            .map(|entry| entry.id)
            .collect();
        assert_eq!(ids.len(), 1);
        expected.push(ids);
    }
    assert_ne!(expected[0], expected[1]);
    db.flush().await.unwrap();
    db.shutdown().await;
    drop(db);

    let reopened = NodeDbLite::open_with_config(storage, config())
        .await
        .unwrap();
    for ((collection, field, coordinate), expected) in pairs.into_iter().zip(expected) {
        let bounds = BoundingBox::new(
            coordinate - 1.0,
            coordinate - 1.0,
            coordinate + 1.0,
            coordinate + 1.0,
        );
        let ids: Vec<_> = reopened
            .spatial_search_bbox(collection, field, &bounds)
            .into_iter()
            .map(|entry| entry.id)
            .collect();
        assert_eq!(ids, expected);
        let other = -coordinate;
        let other_bounds = BoundingBox::new(other - 1.0, other - 1.0, other + 1.0, other + 1.0);
        assert!(
            reopened
                .spatial_search_bbox(collection, field, &other_bounds)
                .is_empty()
        );
    }
    reopened.shutdown().await;
}

#[tokio::test]
async fn completed_empty_spatial_checkpoint_suppresses_source_geometry_rebuild() {
    let storage = PagedbStorageMem::open_in_memory().await.unwrap();
    let db = NodeDbLite::open_with_config(storage.clone(), config())
        .await
        .unwrap();
    let mut document = Document::new("row");
    document.set(
        "point",
        Value::String(r#"{"type":"Point","coordinates":[12.0,13.0]}"#.into()),
    );
    db.document_put("source", document).await.unwrap();
    db.rebuild_spatial_indices().await.expect("spatial rebuild");
    let bounds = BoundingBox::new(11.0, 12.0, 13.0, 14.0);
    assert_eq!(db.spatial_search_bbox("source", "point", &bounds).len(), 1);
    db.flush().await.unwrap();
    checkpoint::flush_spatial(&storage, &[], &std::collections::HashMap::new(), 1)
        .await
        .unwrap();
    crate::engine::fts::checkpoint::persist_checkpoint_incomplete(&storage)
        .await
        .unwrap();
    drop(db);

    let reopened = NodeDbLite::open_with_config(storage, config())
        .await
        .unwrap();
    assert!(
        reopened
            .document_get("source", "row")
            .await
            .unwrap()
            .is_some()
    );
    assert!(
        reopened
            .spatial_search_bbox("source", "point", &bounds)
            .is_empty()
    );
    reopened.shutdown().await;
}
