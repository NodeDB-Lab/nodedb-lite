// SPDX-License-Identifier: Apache-2.0

//! Retire the vector segments no graph head references, without leaking one on a crash.
//!
//! Each graph head names one segment by its stamp, so a head with a new stamp
//! supersedes the segment of the head before it. Each index keeps a ledger row
//! of the segment names that no head can reference once their write settles:
//!
//! 1. [`write`] records a new segment name in the ledger before it writes the segment.
//! 2. The batch that commits the new head carries the ledger op [`write`] returns.
//!    That op removes the new name and adds the superseded head's name.
//! 3. [`drain`] runs after that batch. It deletes every ledger segment except
//!    the head's, then clears the ledger.
//!
//! A crash before step 2 leaves the new name in the ledger, and the old head
//! stays current. A crash after step 2 leaves the old head's name in the
//! ledger. The next [`drain`] of the index deletes either one.
//!
//! A dropped index has no head and no ledger row left. The batch that drops
//! it moves every segment name its head and ledger hold into one row for the
//! whole database, from [`stage_drop`]. [`drain_dropped`] deletes those
//! segments after that batch. A flush and a compaction drain it too, so a
//! crash after the drop batch still deletes them. Each name carries the
//! dropped incarnation's stamp, so no head of a recreated index shares it.

use nodedb_types::Namespace;

use crate::engine::vector::VectorIndexKey;
use crate::engine::vector::durable::validate::{decode_saved, invalid_saved};
use crate::error::LiteError;
use crate::storage::engine::{StorageEngine, WriteOp};
use crate::storage::vector_segment_ext::VectorSegmentExt;

/// The vectors of one segment in node order: `(dim, vectors, surrogates)`.
pub(crate) type SegmentPayload = (usize, Vec<Vec<f32>>, Vec<u64>);

/// Write `payload` as the segment `name` of `key`, and return the ledger op
/// the batch that commits the head of `name` must carry.
///
/// `None` as the payload writes no segment: the head serves an empty graph.
/// Returns `None` when the ledger row keeps its stored value.
pub(crate) async fn write<S: StorageEngine>(
    storage: &S,
    ext: &dyn VectorSegmentExt,
    key: &VectorIndexKey,
    name: &str,
    payload: Option<SegmentPayload>,
) -> Result<Option<WriteOp>, LiteError> {
    let head = head_name(storage, key).await?;
    let mut stored = read(storage, key).await?;
    let mut ledger = stored.clone();
    if let Some((dim, vectors, surrogates)) = payload {
        if head.as_deref() != Some(name) && !ledger.iter().any(|entry| entry == name) {
            ledger.push(name.to_owned());
            storage.batch_write(&[op(key, &ledger)?]).await?;
            stored = ledger.clone();
        }
        ext.write_vector_segment(name, dim, &vectors, &surrogates)
            .await?;
    }
    ledger.retain(|entry| entry != name);
    if let Some(head) = head
        && head != name
        && !ledger.contains(&head)
    {
        ledger.push(head);
    }
    if ledger == stored {
        return Ok(None);
    }
    op(key, &ledger).map(Some)
}

/// Delete every ledger segment of `key` except the current head's, then clear the ledger.
///
/// Call it after the batch that carries the ledger op of [`write`] commits.
pub(crate) async fn drain<S: StorageEngine>(
    storage: &S,
    ext: &dyn VectorSegmentExt,
    key: &VectorIndexKey,
) -> Result<(), LiteError> {
    let ledger = read(storage, key).await?;
    if ledger.is_empty() {
        return Ok(());
    }
    let head = head_name(storage, key).await?;
    for name in &ledger {
        if head.as_deref() != Some(name.as_str()) {
            ext.delete_vector_segment(name).await?;
        }
    }
    storage.batch_write(&[op(key, &[])?]).await
}

/// The row naming the segments of dropped indexes that await deletion.
const DROPPED_KEY: &[u8] = b"vseg_dropped";

/// The ops that move every segment `key`'s head and ledger name to the dropped row.
///
/// The batch that deletes `key`'s head must carry them. [`drain_dropped`] runs after it.
pub(crate) async fn stage_drop<S: StorageEngine>(
    storage: &S,
    key: &VectorIndexKey,
) -> Result<Vec<WriteOp>, LiteError> {
    let mut names = read(storage, key).await?;
    if let Some(head) = head_name(storage, key).await? {
        names.push(head);
    }
    let mut ops = vec![op(key, &[])?];
    if names.is_empty() {
        return Ok(ops);
    }
    let mut dropped = read_row(storage, DROPPED_KEY).await?;
    for name in names {
        if !dropped.contains(&name) {
            dropped.push(name);
        }
    }
    ops.push(row_op(
        DROPPED_KEY.to_vec(),
        &dropped,
        "dropped vector segments",
    )?);
    Ok(ops)
}

/// Delete every segment the dropped row names, then clear the row.
pub(crate) async fn drain_dropped<S: StorageEngine>(
    storage: &S,
    ext: &dyn VectorSegmentExt,
) -> Result<(), LiteError> {
    let dropped = read_row(storage, DROPPED_KEY).await?;
    if dropped.is_empty() {
        return Ok(());
    }
    for name in &dropped {
        ext.delete_vector_segment(name).await?;
    }
    storage
        .batch_write(&[row_op(
            DROPPED_KEY.to_vec(),
            &[],
            "dropped vector segments",
        )?])
        .await
}

/// The segment name of the stored graph head of `key`.
///
/// An unreadable head names no segment a load can attach, so it returns `None`.
async fn head_name<S: StorageEngine>(
    storage: &S,
    key: &VectorIndexKey,
) -> Result<Option<String>, LiteError> {
    let raw = key.checkpoint_key()?;
    let Some(envelope) = storage.get(Namespace::Vector, &raw).await? else {
        return Ok(None);
    };
    let Ok(graph) = crate::engine::vector::checkpoint::decode_checkpoint(&raw, &envelope) else {
        return Ok(None);
    };
    crate::engine::vector::checkpoint::backing_name(key, &graph.stamp).map(Some)
}

async fn read<S: StorageEngine>(
    storage: &S,
    key: &VectorIndexKey,
) -> Result<Vec<String>, LiteError> {
    read_row(storage, &key.segment_ledger_key()?).await
}

async fn read_row<S: StorageEngine>(storage: &S, raw: &[u8]) -> Result<Vec<String>, LiteError> {
    let Some(envelope) = storage.get(Namespace::Vector, raw).await? else {
        return Ok(Vec::new());
    };
    let bytes = crate::storage::checksum::unwrap(&envelope)
        .ok_or_else(|| invalid_saved(raw, "segment name list checksum mismatch"))?;
    decode_saved(raw, &bytes)
}

/// The ledger row holding `names`. An empty ledger has no row.
fn op(key: &VectorIndexKey, names: &[String]) -> Result<WriteOp, LiteError> {
    row_op(key.segment_ledger_key()?, names, "vector segment ledger")
}

/// The row `raw` holding `names`. An empty list has no row.
fn row_op(raw: Vec<u8>, names: &[String], label: &str) -> Result<WriteOp, LiteError> {
    if names.is_empty() {
        return Ok(WriteOp::Delete {
            ns: Namespace::Vector,
            key: raw,
        });
    }
    let bytes =
        zerompk::to_msgpack_vec(&names.to_vec()).map_err(|error| LiteError::Serialization {
            detail: format!("encode {label}: {error}"),
        })?;
    Ok(WriteOp::Put {
        ns: Namespace::Vector,
        key: raw,
        value: crate::storage::checksum::wrap(&bytes),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::pagedb_storage::PagedbStorageMem;

    fn payload() -> Option<SegmentPayload> {
        Some((2, vec![vec![1.0, 2.0]], vec![7]))
    }

    async fn exists(storage: &PagedbStorageMem, name: &str) -> bool {
        storage.open_vector_segment(name).await.unwrap().is_some()
    }

    /// A segment whose head never commits stays in the ledger, and the next drain deletes it.
    #[tokio::test]
    async fn an_uncommitted_segment_is_deleted_by_the_next_drain() {
        let storage = PagedbStorageMem::open_in_memory().await.unwrap();
        let key = VectorIndexKey::new("v", "");
        let pending = write(&storage, &storage, &key, "orphan", payload())
            .await
            .unwrap();
        assert!(pending.is_some(), "the commit op removes the intent");
        assert!(exists(&storage, "orphan").await);
        assert_eq!(read(&storage, &key).await.unwrap(), vec!["orphan"]);
        drain(&storage, &storage, &key).await.unwrap();
        assert!(!exists(&storage, "orphan").await);
        assert!(read(&storage, &key).await.unwrap().is_empty());
        assert!(
            storage
                .get(Namespace::Vector, &key.segment_ledger_key().unwrap())
                .await
                .unwrap()
                .is_none(),
            "an empty ledger has no row"
        );
    }

    /// A drop moves the head's and the ledger's segments to the dropped row, and its drain deletes them.
    #[tokio::test]
    async fn a_drop_deletes_every_segment_of_the_index() {
        let storage = PagedbStorageMem::open_in_memory().await.unwrap();
        let key = VectorIndexKey::new("v", "");
        let pending = write(&storage, &storage, &key, "orphan", payload())
            .await
            .unwrap();
        assert!(pending.is_some());
        let ops = stage_drop(&storage, &key).await.unwrap();
        storage.batch_write(&ops).await.unwrap();
        assert!(read(&storage, &key).await.unwrap().is_empty());
        assert_eq!(
            read_row(&storage, DROPPED_KEY).await.unwrap(),
            vec!["orphan"]
        );
        drain_dropped(&storage, &storage).await.unwrap();
        assert!(!exists(&storage, "orphan").await);
        assert!(read_row(&storage, DROPPED_KEY).await.unwrap().is_empty());
    }

    /// A committed head leaves an empty ledger, and a rewrite of the head's own name writes no ledger row.
    #[tokio::test]
    async fn a_committed_write_clears_its_intent() {
        let storage = PagedbStorageMem::open_in_memory().await.unwrap();
        let key = VectorIndexKey::new("v", "");
        let op = write(&storage, &storage, &key, "first", payload())
            .await
            .unwrap()
            .unwrap();
        storage.batch_write(&[op]).await.unwrap();
        assert!(read(&storage, &key).await.unwrap().is_empty());
        drain(&storage, &storage, &key).await.unwrap();
        assert!(
            exists(&storage, "first").await,
            "an unretired segment stays"
        );
    }
}
