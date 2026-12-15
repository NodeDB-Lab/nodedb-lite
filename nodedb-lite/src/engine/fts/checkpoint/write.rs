// SPDX-License-Identifier: Apache-2.0

//! Replace exact checkpoint records and retire their unreachable artifacts.

#[cfg(test)]
use std::collections::HashSet;

use nodedb_types::Namespace;
use nodedb_types::error::{NodeDbError, NodeDbResult};

use super::format::{PostingsBlob, posting_key, posting_prefix, segment_name};
#[cfg(test)]
use super::keys::{StoredKey, decode_key};
use super::payload;
use super::serialize::FtsFlushCapture;
#[cfg(test)]
use super::serialize::SegmentWrites;
use crate::storage::engine::{StorageEngine, WriteOp};
use crate::storage::prefix_deletes::deletes_under;

/// Write only dirty/removed FTS artifacts without sweeping clean indexes.
pub(crate) async fn write_serialized_fts_selective<S: StorageEngine>(
    storage: &S,
    capture: FtsFlushCapture,
) -> NodeDbResult<()> {
    let FtsFlushCapture {
        mut ops,
        segment_writes,
        clear_postings,
        ..
    } = capture;
    if ops.is_empty() && segment_writes.is_empty() && clear_postings.is_empty() {
        return Ok(());
    }

    #[cfg(not(target_arch = "wasm32"))]
    if let Some(segments) = storage.as_fts_segment_ext() {
        for key in clear_postings {
            let name = segment_name(&key)?;
            segments.delete_fts_segment(&name).await?;
        }
        for (identity, blob) in segment_writes {
            let name = segment_name(&identity)?;
            segments.write_fts_segment(&name, &blob).await?;
        }
        return storage.batch_write(&ops).await.map_err(NodeDbError::from);
    }

    for key in clear_postings {
        let prefix = posting_prefix(&key)?;
        ops.extend(
            deletes_under(storage, Namespace::Fts, &prefix)
                .await
                .map_err(|e| NodeDbError::storage(e.to_string()))?,
        );
    }
    for (identity, blob) in segment_writes {
        let prefix = posting_prefix(&identity)?;
        ops.extend(
            deletes_under(storage, Namespace::Fts, &prefix)
                .await
                .map_err(|e| NodeDbError::storage(e.to_string()))?,
        );
        let entries: PostingsBlob = payload::decode(segment_name(&identity)?.as_bytes(), &blob)?;
        for (term, postings) in entries {
            let value = zerompk::to_msgpack_vec(&postings)
                .map_err(|error| NodeDbError::serialization("msgpack", error))?;
            ops.push(WriteOp::Put {
                ns: Namespace::Fts,
                key: posting_key(&identity, &term)?,
                value,
            });
        }
    }
    storage.batch_write(&ops).await.map_err(NodeDbError::from)
}

/// Scan keys only. Canonical orphan artifacts remain owned by this checkpoint.
#[cfg(test)]
async fn sweep_stale_keys<S: StorageEngine>(
    storage: &S,
    ops: &mut Vec<WriteOp>,
) -> NodeDbResult<Vec<String>> {
    let written: HashSet<_> = ops
        .iter()
        .filter_map(|op| match op {
            WriteOp::Put {
                ns: Namespace::Fts,
                key,
                ..
            } => Some(key.clone()),
            _ => None,
        })
        .collect();
    let mut segments = Vec::new();
    let mut start: Option<Vec<u8>> = None;
    loop {
        let keys = storage
            .scan_keys_range(Namespace::Fts, start.as_deref(), None, 128)
            .await?;
        if keys.is_empty() {
            break;
        }
        for key in &keys {
            if let StoredKey::Segment(identity) = decode_key(key)? {
                segments.push(segment_name(&identity)?);
            } else if !written.contains(key) {
                ops.push(WriteOp::Delete {
                    ns: Namespace::Fts,
                    key: key.clone(),
                });
            }
        }
        if let Some(mut last) = keys.into_iter().last() {
            last.push(0);
            start = Some(last);
        }
    }
    Ok(segments)
}

/// Write a captured full checkpoint using native objects or exact per-term records.
#[cfg(test)]
pub(crate) async fn write_serialized_fts<S: StorageEngine>(
    storage: &S,
    mut ops: Vec<WriteOp>,
    segment_writes: SegmentWrites,
) -> NodeDbResult<()> {
    #[cfg(not(target_arch = "wasm32"))]
    if let Some(segments) = storage.as_fts_segment_ext() {
        let existing = sweep_stale_keys(storage, &mut ops).await?;
        let mut written = HashSet::with_capacity(segment_writes.len());
        for (identity, blob) in segment_writes {
            let name = segment_name(&identity)?;
            segments.write_fts_segment(&name, &blob).await?;
            written.insert(name);
        }
        for name in existing {
            if !written.contains(&name) {
                segments.delete_fts_segment(&name).await?;
            }
        }
        return storage.batch_write(&ops).await.map_err(NodeDbError::from);
    }

    for (identity, blob) in segment_writes {
        let entries: PostingsBlob = payload::decode(segment_name(&identity)?.as_bytes(), &blob)?;
        for (term, postings) in entries {
            let value = zerompk::to_msgpack_vec(&postings)
                .map_err(|error| NodeDbError::serialization("msgpack", error))?;
            ops.push(WriteOp::Put {
                ns: Namespace::Fts,
                key: posting_key(&identity, &term)?,
                value,
            });
        }
    }
    let existing_segments = sweep_stale_keys(storage, &mut ops).await?;
    if !existing_segments.is_empty() {
        return Err(NodeDbError::storage(
            "FTS native segments cannot be retired without their segment store",
        ));
    }
    storage.batch_write(&ops).await.map_err(NodeDbError::from)
}
