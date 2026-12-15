// SPDX-License-Identifier: Apache-2.0

//! Serialize [`FtsCollectionManager`](crate::engine::fts::FtsCollectionManager)
//! state into write ops, without I/O.

use std::collections::{HashMap, HashSet};

use nodedb_fts::backend::FtsBackend;
use nodedb_fts::backend::memory::MemoryBackend;
use nodedb_fts::{FtsIndex, IndexScope};
use nodedb_types::Namespace;
use nodedb_types::Surrogate;
use nodedb_types::error::{NodeDbError, NodeDbResult};

use super::format::{
    COLLECTIONS_KEY, DB, FtsSurrogateState, LAYOUT_KEY, LAYOUT_PER_FIELD, META_SUBKEYS,
    PostingsBlob, SURROGATES_KEY, TID, compact_to_ser, doclens_key, meta_key,
};
use crate::engine::fts::key::FtsIndexKey;
use crate::storage::engine::WriteOp;

fn put(key: Vec<u8>, value: Vec<u8>) -> WriteOp {
    WriteOp::Put {
        ns: Namespace::Fts,
        key,
        value,
    }
}

fn to_msgpack<T: zerompk::ToMessagePack>(value: &T) -> NodeDbResult<Vec<u8>> {
    zerompk::to_msgpack_vec(value).map_err(|e| NodeDbError::serialization("msgpack", e))
}

/// Serialize bare term postings under their enclosing structured index identity.
///
/// Returns `None` if the memtable has no terms (empty index — nothing to write).
fn serialize_postings_blob(
    index_key: &FtsIndexKey,
    idx: &FtsIndex<MemoryBackend>,
) -> NodeDbResult<Option<Vec<u8>>> {
    let mt = idx.memtable();
    let scope = index_key.scope();
    let mut entries: PostingsBlob = Vec::new();

    for term in mt.terms(DB, TID, scope) {
        let postings = mt.get_postings(DB, TID, scope, &term);
        if postings.is_empty() {
            continue;
        }
        entries.push((term, {
            let mut values: Vec<_> = postings.iter().map(compact_to_ser).collect();
            values.sort_by_key(|value| value.0);
            values
        }));
    }

    entries.sort_by(|left, right| left.0.cmp(&right.0));
    if entries.is_empty() {
        return Ok(None);
    }
    to_msgpack(&entries).map(Some)
}

/// Collect KV `WriteOp`s for doc-lengths and meta blobs (always on B+ tree).
fn metadata_ops_for_index(
    index_key: &FtsIndexKey,
    idx: &FtsIndex<MemoryBackend>,
    ops: &mut Vec<WriteOp>,
) -> NodeDbResult<()> {
    let mt = idx.memtable();
    let scope = index_key.scope();

    // ── Doc lengths (per-doc lengths needed by BM25 scoring) ─────────────────
    let mut surrogates: Vec<u32> = mt
        .terms(DB, TID, scope)
        .iter()
        .flat_map(|t| {
            mt.get_postings(DB, TID, scope, t)
                .into_iter()
                .map(|p| p.doc_id.0)
        })
        .collect();
    surrogates.sort_unstable();
    surrogates.dedup();

    let mut doclens: Vec<(u32, u32)> = Vec::with_capacity(surrogates.len());
    for &s in &surrogates {
        if let Some(len) = idx
            .backend()
            .read_doc_length(DB, TID, scope, Surrogate(s))
            .map_err(|e| NodeDbError::storage(format!("fts doc_len: {e}")))?
        {
            doclens.push((s, len));
        }
    }
    ops.push(put(doclens_key(index_key)?, to_msgpack(&doclens)?));

    // ── Meta blobs (fieldnorms, analyzer, language) ───────────────────────────
    for &subkey in META_SUBKEYS {
        if let Some(data) = idx
            .backend()
            .read_meta(
                DB,
                TID,
                if subkey == "fieldnorms" {
                    scope
                } else {
                    IndexScope::document(index_key.collection())
                },
                subkey,
            )
            .map_err(|e| NodeDbError::storage(format!("fts meta read: {e}")))?
        {
            ops.push(put(meta_key(index_key, subkey)?, data));
        }
    }

    Ok(())
}

/// `(index_key, blob)` posting segments of one checkpoint.
pub(crate) type SegmentWrites = Vec<(FtsIndexKey, Vec<u8>)>;

/// Captured dirty FTS checkpoint ops, segment writes, and keys whose postings must be cleared.
pub(crate) struct FtsFlushCapture {
    pub(crate) ops: Vec<WriteOp>,
    pub(crate) segment_writes: SegmentWrites,
    pub(crate) clear_postings: Vec<FtsIndexKey>,
    pub(crate) epoch: u64,
    pub(crate) needs_complete: bool,
}

/// Serialize only dirty/removed FTS indexes and dirty metadata (no I/O).
pub(crate) fn serialize_fts_selective(
    indices: &HashMap<FtsIndexKey, FtsIndex<MemoryBackend>>,
    dirty_indexes: &HashSet<FtsIndexKey>,
    removed_indexes: &HashSet<FtsIndexKey>,
    surrogates: Option<(&HashMap<String, u32>, u32)>,
    catalog_dirty: bool,
) -> NodeDbResult<FtsFlushCapture> {
    let mut ops: Vec<WriteOp> = Vec::new();
    let mut segment_writes: SegmentWrites = Vec::new();
    let mut clear_postings: Vec<FtsIndexKey> = Vec::new();

    if !dirty_indexes.is_empty()
        || !removed_indexes.is_empty()
        || surrogates.is_some()
        || catalog_dirty
    {
        ops.push(
            super::trust::checkpoint_incomplete_op()
                .map_err(|e| NodeDbError::storage(e.to_string()))?,
        );
    }

    if catalog_dirty {
        let mut index_keys: Vec<_> = indices
            .keys()
            .map(|key| (key.collection(), key.field()))
            .collect();
        index_keys.sort_unstable();
        ops.push(put(COLLECTIONS_KEY.to_vec(), to_msgpack(&index_keys)?));
        ops.push(put(LAYOUT_KEY.to_vec(), vec![LAYOUT_PER_FIELD]));
    }

    if let Some((id_to_surrogate, next_surrogate)) = surrogates {
        let surrogate_state = FtsSurrogateState {
            id_to_surrogate: id_to_surrogate
                .iter()
                .map(|(k, v)| (k.clone(), *v))
                .collect(),
            next_surrogate,
        };
        ops.push(put(SURROGATES_KEY.to_vec(), to_msgpack(&surrogate_state)?));
    }

    for key in removed_indexes {
        if indices.contains_key(key) {
            continue;
        }
        ops.push(WriteOp::Delete {
            ns: Namespace::Fts,
            key: doclens_key(key)?,
        });
        for &subkey in META_SUBKEYS {
            ops.push(WriteOp::Delete {
                ns: Namespace::Fts,
                key: meta_key(key, subkey)?,
            });
        }
        clear_postings.push(key.clone());
    }

    for key in dirty_indexes {
        let Some(idx) = indices.get(key) else {
            continue;
        };
        metadata_ops_for_index(key, idx, &mut ops)?;
        if let Some(blob) = serialize_postings_blob(key, idx)? {
            segment_writes.push((key.clone(), blob));
        } else {
            clear_postings.push(key.clone());
        }
    }

    Ok(FtsFlushCapture {
        ops,
        segment_writes,
        clear_postings,
        epoch: 0,
        needs_complete: false,
    })
}

/// Serialize FTS state into write ops (no I/O, safe to call while holding a
/// mutex guard). Returns `(kv_ops, segment_writes)`. The caller writes
/// `segment_writes` through `FtsSegmentExt::write_fts_segment` when the
/// backend has one.
#[cfg(test)]
pub(crate) fn serialize_fts(
    indices: &HashMap<FtsIndexKey, FtsIndex<MemoryBackend>>,
    id_to_surrogate: &HashMap<String, u32>,
    next_surrogate: u32,
) -> NodeDbResult<(Vec<WriteOp>, SegmentWrites)> {
    let mut ops: Vec<WriteOp> = Vec::new();
    let mut segment_writes: SegmentWrites = Vec::new();

    // ── Collection list, layout version, surrogate maps ──────────────────────
    let mut index_keys: Vec<_> = indices
        .keys()
        .map(|key| (key.collection(), key.field()))
        .collect();
    index_keys.sort_unstable();
    ops.push(put(COLLECTIONS_KEY.to_vec(), to_msgpack(&index_keys)?));
    ops.push(put(LAYOUT_KEY.to_vec(), vec![LAYOUT_PER_FIELD]));
    let surrogate_state = FtsSurrogateState {
        id_to_surrogate: id_to_surrogate
            .iter()
            .map(|(k, v)| (k.clone(), *v))
            .collect(),
        next_surrogate,
    };
    ops.push(put(SURROGATES_KEY.to_vec(), to_msgpack(&surrogate_state)?));

    // ── Per-index data ────────────────────────────────────────────────────────
    for (key, idx) in indices {
        // Always collect metadata ops (doc-lengths, meta blobs) onto B+ tree.
        metadata_ops_for_index(key, idx, &mut ops)?;

        // Collect posting data: dispatched to pagedb segments or unpacked
        // into per-term KV entries at write time. Indices with no terms
        // produce no segment write.
        if let Some(blob) = serialize_postings_blob(key, idx)? {
            segment_writes.push((key.clone(), blob));
        }
    }

    Ok((ops, segment_writes))
}
