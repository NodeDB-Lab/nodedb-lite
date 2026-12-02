// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::PagedbStorageMem;

async fn records(storage: &PagedbStorageMem) -> Vec<(Vec<u8>, Vec<u8>)> {
    storage.scan_prefix(Namespace::Vector, b"").await.unwrap()
}

async fn assert_rejected_unchanged(key: Vec<u8>, value: Vec<u8>, marker: bool) {
    let storage = PagedbStorageMem::open_in_memory().await.unwrap();
    storage
        .put(Namespace::Vector, b"dense:retained", b"dense bytes")
        .await
        .unwrap();
    if marker {
        storage
            .put(Namespace::Vector, MARKER_KEY, b"")
            .await
            .unwrap();
    }
    storage.put(Namespace::Vector, &key, &value).await.unwrap();
    let before = records(&storage).await;
    let error = restore_sparse(&storage)
        .await
        .err()
        .expect("invalid checkpoint rejected");
    let message = error.to_string();
    assert!(message.contains("sparse"), "{message}");
    assert!(message.contains(&format!("{key:02X?}")), "{message}");
    assert!(message.contains("export and rebuild"), "{message}");
    assert_eq!(records(&storage).await, before);
}

#[tokio::test]
async fn invalid_keys_and_marker_payloads_preserve_records() {
    for key in [
        b"sparse:_indices".as_slice(),
        b"sparse:docs:emb:docs",
        b"sparse:\xFF\x02",
        b"sparse:\xFF\x01\x00",
    ] {
        assert_rejected_unchanged(key.to_vec(), b"original bytes".to_vec(), true).await;
    }
    assert_rejected_unchanged(MARKER_KEY.to_vec(), b"nonempty".to_vec(), false).await;
    let key = SparseIndexKey::new("orphan", "field")
        .documents_key()
        .unwrap();
    let valid = zerompk::to_msgpack_vec(&Vec::<SerDocument>::new()).unwrap();
    assert_rejected_unchanged(key, valid, false).await;
}

#[tokio::test]
async fn invalid_document_payloads_preserve_records() {
    let key = SparseIndexKey::new("c", "f").documents_key().unwrap();
    for bytes in [Vec::new(), vec![0xC0], vec![0x90, 0xC0], vec![0xFF]] {
        assert_rejected_unchanged(key.clone(), bytes, true).await;
    }
    let duplicate_docs = vec![
        ("d".to_owned(), vec![(1u32, 1.0f32)]),
        ("d".to_owned(), Vec::new()),
    ];
    assert_rejected_unchanged(
        key.clone(),
        zerompk::to_msgpack_vec(&duplicate_docs).unwrap(),
        true,
    )
    .await;
    for entries in [
        vec![(1, f32::NAN)],
        vec![(1, f32::INFINITY)],
        vec![(1, 0.0)],
        vec![(1, -0.0)],
        vec![(2, 1.0), (1, 1.0)],
        vec![(1, 1.0), (1, 2.0)],
    ] {
        let documents: Vec<SerDocument> = vec![("d".to_owned(), entries)];
        assert_rejected_unchanged(
            key.clone(),
            zerompk::to_msgpack_vec(&documents).unwrap(),
            true,
        )
        .await;
    }
}

#[tokio::test]
async fn replacement_rejects_incompatible_stored_keys_without_mutation() {
    let storage = PagedbStorageMem::open_in_memory().await.unwrap();
    storage
        .put(
            Namespace::Vector,
            b"sparse:_indices",
            b"original checkpoint",
        )
        .await
        .unwrap();
    let before = records(&storage).await;
    let checkpoint = serialize_sparse(&HashMap::new()).unwrap();
    assert!(write_serialized_sparse(&storage, checkpoint).await.is_err());
    assert_eq!(records(&storage).await, before);
}

#[tokio::test]
async fn malformed_keys_after_multiple_pages_are_rejected() {
    let storage = PagedbStorageMem::open_in_memory().await.unwrap();
    let mut writes = vec![serialize_checkpoint_marker()];
    for i in 0..270 {
        writes.push(
            serialize_index_documents(&SparseIndexKey::new("c", &format!("f{i}")), &[]).unwrap(),
        );
    }
    let malformed = b"sparse:\xFF\xFE";
    writes.push(WriteOp::Put {
        ns: Namespace::Vector,
        key: malformed.to_vec(),
        value: b"evidence".to_vec(),
    });
    storage.batch_write(&writes).await.unwrap();
    let before = records(&storage).await;
    let error = restore_sparse(&storage)
        .await
        .err()
        .expect("malformed tail rejected");
    assert!(error.to_string().contains(&format!("{malformed:02X?}")));
    assert_eq!(records(&storage).await, before);
}
