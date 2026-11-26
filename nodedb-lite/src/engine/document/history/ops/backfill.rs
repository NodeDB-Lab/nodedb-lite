// SPDX-License-Identifier: Apache-2.0

//! Rebuild current pointers from authoritative document history.

use nodedb_types::Namespace;

use crate::error::LiteError;
use crate::storage::engine::{StorageEngine, WriteOp};

use super::super::key::{coll_prefix, decode_versioned_key, format_sys_from, latest_version_key};
use super::super::value::{VersionTag, decode_value};

/// Populate the `LatestVersion` index for `collection` from existing history rows.
///
/// Recompute missing or stale pointers during collection open.
///
/// Pages retain one document across boundaries. Pointer writes use bounded batches.
pub async fn backfill_latest_version<S: StorageEngine>(
    storage: &S,
    collection: &str,
) -> Result<(), LiteError> {
    backfill_pages(storage, collection, 128, 8 * 1024 * 1024).await
}

/// Check every `LatestVersion` pointer of `collection` against its history,
/// and write nothing.
///
/// A read-only open runs this instead of the backfill. A missing or stale
/// pointer fails with [`LiteError::WritableOpenRequired`]: bitemporal reads
/// follow the stored pointers, and only a writable open repairs them.
pub async fn verify_latest_version<S: StorageEngine>(
    storage: &S,
    collection: &str,
) -> Result<(), LiteError> {
    walk_pages(
        storage,
        collection,
        128,
        8 * 1024 * 1024,
        PointerAction::Verify,
    )
    .await
}

/// What a history walk does with each recomputed pointer.
#[derive(Clone, Copy, PartialEq, Eq)]
enum PointerAction {
    /// Write the pointer in bounded batches.
    Write,
    /// Compare the pointer with the stored one.
    Verify,
}

async fn backfill_pages<S: StorageEngine>(
    storage: &S,
    collection: &str,
    max_records: usize,
    max_bytes: usize,
) -> Result<(), LiteError> {
    walk_pages(
        storage,
        collection,
        max_records,
        max_bytes,
        PointerAction::Write,
    )
    .await
}

async fn walk_pages<S: StorageEngine>(
    storage: &S,
    collection: &str,
    max_records: usize,
    max_bytes: usize,
    action: PointerAction,
) -> Result<(), LiteError> {
    let prefix = coll_prefix(collection);
    let mut cursor: Option<Vec<u8>> = None;
    let mut latest: Option<(String, i64, VersionTag)> = None;
    let mut operations = Vec::new();
    let mut operation_bytes = 0usize;
    loop {
        let page = storage
            .scan_prefix_from_budgeted(
                Namespace::DocumentHistory,
                &prefix,
                cursor.as_deref(),
                max_records,
                max_bytes,
            )
            .await?;
        if page.entries.is_empty() {
            break;
        }
        for (key, value) in page.entries {
            cursor = Some(key.clone());
            let (_, id, timestamp) = decode_versioned_key(&key)?;
            let decoded = decode_value(&value)?;
            if latest
                .as_ref()
                .is_some_and(|(previous, _, _)| previous != &id)
                && let Some(previous) = latest.take()
            {
                match action {
                    PointerAction::Write => {
                        queue_pointer(
                            storage,
                            collection,
                            previous,
                            &mut operations,
                            &mut operation_bytes,
                            max_records,
                            max_bytes,
                        )
                        .await?
                    }
                    PointerAction::Verify => verify_pointer(storage, collection, previous).await?,
                }
            }
            match &mut latest {
                Some((_, previous, tag)) if timestamp >= *previous => {
                    *previous = timestamp;
                    *tag = decoded.tag;
                }
                None => latest = Some((id, timestamp, decoded.tag)),
                _ => {}
            }
        }
    }
    if let Some(previous) = latest {
        match action {
            PointerAction::Write => {
                queue_pointer(
                    storage,
                    collection,
                    previous,
                    &mut operations,
                    &mut operation_bytes,
                    max_records,
                    max_bytes,
                )
                .await?
            }
            PointerAction::Verify => verify_pointer(storage, collection, previous).await?,
        }
    }
    if !operations.is_empty() {
        storage.batch_write(&operations).await?;
    }
    Ok(())
}

/// Fail unless the stored pointer of one document is the one its history names.
async fn verify_pointer<S: StorageEngine>(
    storage: &S,
    collection: &str,
    (id, timestamp, tag): (String, i64, VersionTag),
) -> Result<(), LiteError> {
    let key = latest_version_key(collection, &id);
    let expected = (tag == VersionTag::Live).then(|| format_sys_from(timestamp).into_bytes());
    let stored = storage.get(Namespace::LatestVersion, &key).await?;
    if stored == expected {
        return Ok(());
    }
    Err(LiteError::WritableOpenRequired {
        detail: format!(
            "the current-version pointer of '{collection}'/'{id}' does not match its history"
        ),
    })
}

async fn queue_pointer<S: StorageEngine>(
    storage: &S,
    collection: &str,
    (id, timestamp, tag): (String, i64, VersionTag),
    operations: &mut Vec<WriteOp>,
    bytes: &mut usize,
    max_records: usize,
    max_bytes: usize,
) -> Result<(), LiteError> {
    let key = latest_version_key(collection, &id);
    let value = if tag == VersionTag::Live {
        format_sys_from(timestamp).into_bytes()
    } else {
        Vec::new()
    };
    let cost = key.len().saturating_add(value.len());
    if cost > max_bytes {
        return Err(LiteError::Backpressure {
            detail: format!(
                "history pointer '{collection}:{id}' exceeds {max_bytes} bytes. Shorten the document ID or increase the source page budget"
            ),
        });
    }
    if !operations.is_empty()
        && (operations.len() >= max_records || cost > max_bytes.saturating_sub(*bytes))
    {
        storage.batch_write(operations).await?;
        operations.clear();
        *bytes = 0;
    }
    *bytes += cost;
    operations.push(if tag == VersionTag::Live {
        WriteOp::Put {
            ns: Namespace::LatestVersion,
            key,
            value,
        }
    } else {
        WriteOp::Delete {
            ns: Namespace::LatestVersion,
            key,
        }
    });
    Ok(())
}

#[cfg(test)]
mod tests {
    use crate::storage::engine::WriteOp;
    use crate::storage::pagedb_storage::PagedbStorageMem;

    use super::super::super::key::versioned_doc_key;
    use super::super::super::value::encode_value;
    use super::super::read::versioned_get_current;
    use super::super::write::versioned_put;
    use super::*;

    #[tokio::test]
    async fn history_page_boundaries_preserve_latest_versions_and_tombstones() {
        let storage = mem_storage().await;
        versioned_put(&storage, "c", "a", b"first", 10, None, None)
            .await
            .unwrap();
        versioned_put(&storage, "c", "a", b"second", 20, None, None)
            .await
            .unwrap();
        super::super::write::versioned_tombstone(&storage, "c", "a", 30, None)
            .await
            .unwrap();
        versioned_put(&storage, "c", "ab", b"neighbor", 10, None, None)
            .await
            .unwrap();
        storage
            .delete(Namespace::LatestVersion, &latest_version_key("c", "ab"))
            .await
            .unwrap();
        backfill_pages(&storage, "c", 1, 4096).await.unwrap();
        assert!(
            versioned_get_current(&storage, "c", "a")
                .await
                .unwrap()
                .is_none()
        );
        assert_eq!(
            versioned_get_current(&storage, "c", "ab")
                .await
                .unwrap()
                .unwrap()
                .body,
            b"neighbor"
        );
    }

    #[tokio::test]
    async fn verification_accepts_current_pointers_and_refuses_a_missing_one() {
        let storage = mem_storage().await;
        versioned_put(&storage, "c", "a", b"first", 10, None, None)
            .await
            .unwrap();
        versioned_put(&storage, "c", "b", b"second", 20, None, None)
            .await
            .unwrap();
        super::super::write::versioned_tombstone(&storage, "c", "b", 30, None)
            .await
            .unwrap();
        verify_latest_version(&storage, "c").await.unwrap();

        storage
            .delete(Namespace::LatestVersion, &latest_version_key("c", "a"))
            .await
            .unwrap();
        assert!(matches!(
            verify_latest_version(&storage, "c").await,
            Err(LiteError::WritableOpenRequired { .. })
        ));
    }

    #[tokio::test]
    async fn canonical_identities_keep_collection_ownership_across_pages() {
        let storage = mem_storage().await;
        let mut ids = vec!["", "\0", "a", "a\0b", "a:b", "ab", "文😀"];
        ids.sort();
        for id in &ids {
            versioned_put(&storage, "a", id, &[], -10, None, None)
                .await
                .unwrap();
            versioned_put(&storage, "a", id, &[], 10, None, None)
                .await
                .unwrap();
            storage
                .delete(Namespace::LatestVersion, &latest_version_key("a", id))
                .await
                .unwrap();
        }
        versioned_put(&storage, "a:b", "c", b"neighbor", 20, None, None)
            .await
            .unwrap();
        versioned_put(&storage, "a", "b:c", &[], 30, None, None)
            .await
            .unwrap();
        backfill_pages(&storage, "a", 1, 4096).await.unwrap();
        ids.push("b:c");
        ids.sort();
        let mut seen = Vec::new();
        let mut cursor = None;
        loop {
            let page = super::super::current_page::current_document_page(
                &storage,
                "a",
                cursor.as_deref(),
                1,
                4096,
            )
            .await
            .unwrap();
            let Some(last) = page.last_key else { break };
            seen.extend(page.entries.into_iter().map(|(_, id, _)| id));
            cursor = Some(last);
        }
        assert_eq!(seen, ids);
        let mut versions = Vec::new();
        let mut cursor = None;
        loop {
            let page = super::super::version_page::document_version_page(
                &storage,
                "a",
                cursor.as_deref(),
                1,
                4096,
            )
            .await
            .unwrap();
            let Some(last) = page.last_key else { break };
            versions.extend(
                page.versions
                    .into_iter()
                    .map(|version| (version.id, version.system_from)),
            );
            cursor = Some(last);
        }
        let mut expected = Vec::new();
        for id in ids {
            if id == "b:c" {
                expected.push((id.to_owned(), 30));
            } else {
                expected.extend([(id.to_owned(), -10), (id.to_owned(), 10)]);
            }
        }
        assert_eq!(versions, expected);
        assert_eq!(
            versioned_get_current(&storage, "a:b", "c")
                .await
                .unwrap()
                .unwrap()
                .body,
            b"neighbor"
        );
        assert!(
            super::super::read::versioned_get_as_of(&storage, "a", "a\0b", -5, None)
                .await
                .unwrap()
                .is_some()
        );
    }

    async fn mem_storage() -> PagedbStorageMem {
        PagedbStorageMem::open_in_memory()
            .await
            .expect("open in-memory storage")
    }

    /// Simulate a database written before the LatestVersion index existed:
    /// write DocumentHistory rows directly (bypassing versioned_put to skip the
    /// pointer write), then call backfill and verify get_current works.
    #[tokio::test]
    async fn backfill_builds_index_from_history() {
        let s = mem_storage().await;

        // Write a history row without the LatestVersion pointer (pre-index state).
        let history_key = versioned_doc_key("c", "d1", 100).unwrap();
        let history_value = encode_value(VersionTag::Live, 100, i64::MAX, b"legacy_body");
        s.batch_write(&[WriteOp::Put {
            ns: Namespace::DocumentHistory,
            key: history_key,
            value: history_value,
        }])
        .await
        .unwrap();

        // No pointer yet.
        let ptr_key = latest_version_key("c", "d1");
        assert!(
            s.get(Namespace::LatestVersion, &ptr_key)
                .await
                .unwrap()
                .is_none(),
            "pointer must be absent before backfill"
        );

        // Run backfill.
        backfill_latest_version(&s, "c").await.unwrap();

        // Pointer now present.
        let ptr = s
            .get(Namespace::LatestVersion, &ptr_key)
            .await
            .unwrap()
            .expect("pointer must exist after backfill");
        assert_eq!(ptr, format_sys_from(100).into_bytes());

        // get_current works via the new pointer.
        let v = versioned_get_current(&s, "c", "d1").await.unwrap().unwrap();
        assert_eq!(v.body, b"legacy_body");
    }

    /// Backfill on a tombstoned doc removes any stale pointer.
    #[tokio::test]
    async fn backfill_removes_stale_pointer_for_tombstoned_doc() {
        let s = mem_storage().await;

        // Write a LIVE history row at t=100 and a TOMBSTONE at t=200 directly,
        // but manually insert a stale LatestVersion pointer pointing at t=100.
        let live_key = versioned_doc_key("c", "d1", 100).unwrap();
        let live_value = encode_value(VersionTag::Live, 100, i64::MAX, b"body");
        let tomb_key = versioned_doc_key("c", "d1", 200).unwrap();
        let tomb_value = encode_value(VersionTag::Tombstone, 200, i64::MAX, &[]);
        let ptr_key = latest_version_key("c", "d1");

        s.batch_write(&[
            WriteOp::Put {
                ns: Namespace::DocumentHistory,
                key: live_key,
                value: live_value,
            },
            WriteOp::Put {
                ns: Namespace::DocumentHistory,
                key: tomb_key,
                value: tomb_value,
            },
            // Stale pointer pointing at the old live row.
            WriteOp::Put {
                ns: Namespace::LatestVersion,
                key: ptr_key.clone(),
                value: format_sys_from(100).into_bytes(),
            },
        ])
        .await
        .unwrap();

        // Backfill corrects the pointer.
        backfill_latest_version(&s, "c").await.unwrap();

        // Pointer must be gone (tombstone is the latest row).
        assert!(
            s.get(Namespace::LatestVersion, &ptr_key)
                .await
                .unwrap()
                .is_none(),
            "stale pointer must be removed after backfill"
        );

        // get_current returns None.
        assert!(
            versioned_get_current(&s, "c", "d1")
                .await
                .unwrap()
                .is_none()
        );
    }

    /// Backfill is idempotent: calling it twice on an up-to-date index is a no-op.
    #[tokio::test]
    async fn backfill_idempotent() {
        let s = mem_storage().await;
        versioned_put(&s, "c", "d1", b"body", 100, None, None)
            .await
            .unwrap();

        // First call (pointer already correct from versioned_put).
        backfill_latest_version(&s, "c").await.unwrap();
        // Second call — must not corrupt anything.
        backfill_latest_version(&s, "c").await.unwrap();

        let v = versioned_get_current(&s, "c", "d1").await.unwrap().unwrap();
        assert_eq!(v.body, b"body");
    }

    /// Backfill on an empty collection is a no-op and does not error.
    #[tokio::test]
    async fn backfill_empty_collection_noop() {
        let s = mem_storage().await;
        backfill_latest_version(&s, "never_written").await.unwrap();
    }
}
