// SPDX-License-Identifier: Apache-2.0

//! KV state the public API keeps in front of storage: the write buffer with
//! its read overlay, the read cache, and the write-order lock.
//!
//! `NodeDbLite` and the query engine share it:
//! - a SQL-path `TRUNCATE` forgets what the buffer and cache hold for the
//!   collection it cleared, so a buffered put cannot reach storage on the
//!   next flush and a cached value is not served after its row is gone;
//! - public-API and SQL writes take one write-order lock, so both enqueue
//!   for sync in the order they applied.

use std::collections::HashMap;
use std::num::NonZeroUsize;
use std::sync::{Arc, Mutex};

use crate::nodedb::lock_ext::LockExt;
use crate::storage::engine::WriteOp;

/// Approximate fixed overhead per cached KV entry (LRU node + Vec headers).
pub(crate) const KV_CACHE_ENTRY_OVERHEAD: usize = 64;

fn kv_entry_bytes(key: &[u8], value: &[u8]) -> usize {
    key.len()
        .saturating_add(value.len())
        .saturating_add(KV_CACHE_ENTRY_OVERHEAD)
}

/// Approximate byte footprint of one encoded KV entry (`collection\0key` + 8-byte TTL + value).
pub(crate) fn kv_encoded_put_bytes(collection: &str, key: &str, value_len: usize) -> usize {
    collection
        .len()
        .saturating_add(1)
        .saturating_add(key.len())
        .saturating_add(value_len)
        .saturating_add(8)
        .saturating_add(KV_CACHE_ENTRY_OVERHEAD)
}

/// Worst-case byte growth of `KvWriteBuffer::record_put` for a new key:
/// `ops_bytes` plus `overlay_bytes` (2x single encoded entry footprint).
pub(crate) fn kv_buffered_put_bytes(collection: &str, key: &str, value_len: usize) -> usize {
    kv_encoded_put_bytes(collection, key, value_len).saturating_mul(2)
}

fn kv_overlay_entry_bytes(key: &[u8], value: &Option<Vec<u8>>) -> usize {
    let val_len = value.as_ref().map_or(0, Vec::len);
    key.len()
        .saturating_add(val_len)
        .saturating_add(KV_CACHE_ENTRY_OVERHEAD)
}

fn write_op_bytes(op: &WriteOp) -> usize {
    match op {
        WriteOp::Put { key, value, .. } => kv_entry_bytes(key, value),
        WriteOp::Delete { key, .. } => key.len().saturating_add(KV_CACHE_ENTRY_OVERHEAD),
    }
}

/// Byte-accounted LRU cache for the KV get hot path.
pub(crate) struct KvReadCache {
    lru: lru::LruCache<Vec<u8>, Vec<u8>>,
    bytes: usize,
}

impl KvReadCache {
    pub(crate) fn new(cache_capacity: NonZeroUsize) -> Self {
        Self {
            lru: lru::LruCache::new(cache_capacity),
            bytes: 0,
        }
    }

    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.lru.len()
    }

    pub(crate) fn bytes(&self) -> usize {
        self.bytes
    }

    pub(crate) fn get(&mut self, key: &[u8]) -> Option<&Vec<u8>> {
        self.lru.get(key)
    }

    #[cfg(test)]
    pub(crate) fn peek(&self, key: &[u8]) -> Option<&Vec<u8>> {
        self.lru.peek(key)
    }

    pub(crate) fn pop(&mut self, key: &[u8]) -> Option<Vec<u8>> {
        let val = self.lru.pop(key)?;
        self.bytes = self.bytes.saturating_sub(kv_entry_bytes(key, &val));
        Some(val)
    }

    #[cfg(test)]
    pub(crate) fn put(&mut self, key: Vec<u8>, value: Vec<u8>) {
        self.put_bounded(key, value, usize::MAX);
    }

    /// Insert `(key, value)` and evict LRU entries until `bytes <= byte_limit`.
    ///
    /// Returns `false` (and skips inserting) when the single entry exceeds
    /// `byte_limit`, preventing one oversized value from wiping the whole cache.
    pub(crate) fn put_bounded(&mut self, key: Vec<u8>, value: Vec<u8>, byte_limit: usize) -> bool {
        let added = kv_entry_bytes(&key, &value);
        if added > byte_limit {
            let _ = self.pop(&key);
            return false;
        }
        if let Some((old_k, old_v)) = self.lru.push(key, value) {
            self.bytes = self.bytes.saturating_sub(kv_entry_bytes(&old_k, &old_v));
        }
        self.bytes = self.bytes.saturating_add(added);
        self.evict_to_bytes(byte_limit);
        true
    }

    /// Evict least-recently-used entries until `bytes <= target_bytes`.
    /// Returns the number of bytes freed.
    pub(crate) fn evict_to_bytes(&mut self, target_bytes: usize) -> usize {
        let before = self.bytes;
        while self.bytes > target_bytes {
            let Some((k, v)) = self.lru.pop_lru() else {
                self.bytes = 0;
                break;
            };
            self.bytes = self.bytes.saturating_sub(kv_entry_bytes(&k, &v));
        }
        before.saturating_sub(self.bytes)
    }

    pub(crate) fn remove_prefix(&mut self, prefix: &[u8]) {
        let stale: Vec<Vec<u8>> = self
            .lru
            .iter()
            .filter(|(key, _)| key.starts_with(prefix))
            .map(|(key, _)| key.clone())
            .collect();
        for key in stale {
            let _ = self.pop(&key);
        }
    }
}

/// Read overlay mapping composite KV keys to encoded values (`None` = tombstone).
pub(crate) type KvOverlay = HashMap<Vec<u8>, Option<Vec<u8>>>;

/// Buffered KV writes for batch commit.
///
/// All public KV read and write methods acquire `Mutex<KvWriteBuffer>` before
/// inspecting or mutating the overlay, so every read-through-overlay access is
/// serialized against concurrent writes. Reads always lock — there is no
/// lock-free fast path.
pub(crate) struct KvWriteBuffer {
    /// Pending write operations for batch commit.
    pub ops: Vec<WriteOp>,
    /// CoW read overlay: maps composite KV key → value (None = deleted).
    /// Lets `kv_get` see uncommitted writes without hitting storage and lets
    /// snapshot capture clone the overlay in O(1).
    pub overlay: Arc<KvOverlay>,
    /// Approximate live bytes held by `ops`.
    pub ops_bytes: usize,
    /// Approximate live bytes held by `overlay`.
    pub overlay_bytes: usize,
}

impl KvWriteBuffer {
    pub(crate) fn total_bytes(&self) -> usize {
        self.ops_bytes.saturating_add(self.overlay_bytes)
    }

    pub(crate) fn record_put(&mut self, key: Vec<u8>, value: Vec<u8>) {
        self.set_overlay(key.clone(), Some(value.clone()));
        let op = WriteOp::Put {
            ns: nodedb_types::Namespace::Kv,
            key,
            value,
        };
        self.ops_bytes = self.ops_bytes.saturating_add(write_op_bytes(&op));
        self.ops.push(op);
    }

    pub(crate) fn record_delete(&mut self, key: Vec<u8>) {
        self.set_overlay(key.clone(), None);
        let op = WriteOp::Delete {
            ns: nodedb_types::Namespace::Kv,
            key,
        };
        self.ops_bytes = self.ops_bytes.saturating_add(write_op_bytes(&op));
        self.ops.push(op);
    }

    pub(crate) fn set_overlay(&mut self, key: Vec<u8>, value: Option<Vec<u8>>) {
        let added = kv_overlay_entry_bytes(&key, &value);
        let old = Arc::make_mut(&mut self.overlay).insert(key.clone(), value);
        if let Some(old_val) = old {
            self.overlay_bytes = self
                .overlay_bytes
                .saturating_sub(kv_overlay_entry_bytes(&key, &old_val));
        }
        self.overlay_bytes = self.overlay_bytes.saturating_add(added);
    }

    pub(crate) fn recompute_bytes(&mut self) {
        self.ops_bytes = self
            .ops
            .iter()
            .fold(0usize, |acc, op| acc.saturating_add(write_op_bytes(op)));
        self.overlay_bytes = self.overlay.iter().fold(0usize, |acc, (k, v)| {
            acc.saturating_add(kv_overlay_entry_bytes(k, v))
        });
    }
}

/// The write buffer and read cache of the public KV API.
pub struct KvLocalState {
    /// Buffered KV writes awaiting batch commit to storage.
    /// `kv_flush()`, the 1024-operation threshold, and `flush()` drain this buffer.
    /// The HashMap overlay lets reads see uncommitted writes.
    pub(crate) write_buf: Mutex<KvWriteBuffer>,
    /// In-memory LRU cache for the KV get hot path.
    ///
    /// Stores raw encoded bytes (8-byte LE deadline + user value) keyed by the
    /// composite KV key (`{collection}\0{user_key}`). TTL expiry is re-checked
    /// on every cache hit so no entry is served past its deadline.
    ///
    /// Capacity is controlled by [`crate::config::LiteConfig::kv_cache_capacity`]
    /// and bounded in bytes by the KV engine memory budget.
    pub(crate) cache: Mutex<KvReadCache>,
    /// Byte budget assigned to `EngineId::Kv` (0 = uncapped for standalone tests).
    kv_budget_bytes: usize,
    /// Serializes public, SQL, and inbound KV writes through durable publication.
    pub(crate) write_order: std::sync::Arc<tokio::sync::Mutex<()>>,
    pub(crate) source_gate: std::sync::Arc<tokio::sync::RwLock<()>>,
    /// The driver of the open transaction block that holds `write_order`.
    /// An ordered KV operation from that driver outside the block is refused.
    pub(crate) block_driver: crate::engine::fts::writer_owner::BlockOwner,
    /// Secondary indexes every commit of the buffer maintains. Set once by
    /// the query engine.
    indexes: std::sync::OnceLock<std::sync::Arc<crate::index::IndexCatalog>>,
}

impl KvLocalState {
    #[cfg(test)]
    pub(crate) fn new(cache_capacity: NonZeroUsize) -> Self {
        Self::with_budget(cache_capacity, 0)
    }

    pub(crate) fn with_budget(cache_capacity: NonZeroUsize, kv_budget_bytes: usize) -> Self {
        Self {
            write_buf: Mutex::new(KvWriteBuffer {
                ops: Vec::with_capacity(1024),
                overlay: Arc::new(HashMap::new()),
                ops_bytes: 0,
                overlay_bytes: 0,
            }),
            cache: Mutex::new(KvReadCache::new(cache_capacity)),
            kv_budget_bytes,
            write_order: std::sync::Arc::new(tokio::sync::Mutex::new(())),
            source_gate: std::sync::Arc::new(tokio::sync::RwLock::new(())),
            block_driver: crate::engine::fts::writer_owner::BlockOwner::default(),
            indexes: std::sync::OnceLock::new(),
        }
    }

    pub(crate) fn kv_budget_bytes(&self) -> usize {
        self.kv_budget_bytes
    }

    /// Maximum bytes the read cache may hold (85% of the KV budget to leave
    /// headroom below the 95% Emergency pressure threshold). Returns
    /// `usize::MAX` when no budget is configured.
    pub(crate) fn cache_byte_limit(&self) -> usize {
        if self.kv_budget_bytes == 0 {
            usize::MAX
        } else {
            self.kv_budget_bytes.saturating_mul(85) / 100
        }
    }

    pub(crate) fn write_buf_bytes(&self) -> usize {
        self.write_buf.lock_or_recover().total_bytes()
    }

    pub(crate) fn cache_bytes(&self) -> usize {
        self.cache.lock_or_recover().bytes()
    }

    pub(crate) fn kv_memory_bytes(&self) -> usize {
        self.write_buf_bytes().saturating_add(self.cache_bytes())
    }

    /// Maintain `catalog`'s key-value indexes from every buffer commit.
    pub(crate) fn set_index_catalog(&self, catalog: std::sync::Arc<crate::index::IndexCatalog>) {
        // Set once, when the query engine is built; a second call keeps the
        // first catalog.
        let _ = self.indexes.set(catalog);
    }

    /// Whether writes to `collection` maintain a key-value index. Such writes
    /// commit directly rather than wait in the buffer, so a unique index
    /// refuses the write that breaks it instead of the batch it lands in.
    pub(crate) fn is_indexed(&self, collection: &str) -> bool {
        self.indexes
            .get()
            .is_some_and(|c| c.has_defs(collection, crate::index::IndexEngine::KeyValue))
    }

    /// Drop every buffered write and cached value whose key belongs to
    /// `collection`. Returns the number of buffered writes dropped.
    pub(crate) fn forget_collection(&self, collection: &str) -> usize {
        let mut prefix = collection.as_bytes().to_vec();
        prefix.push(0);
        let dropped = {
            let mut buf = self.write_buf.lock_or_recover();
            let before = buf.ops.len();
            buf.ops.retain(|op| {
                let key = match op {
                    WriteOp::Put { key, .. } | WriteOp::Delete { key, .. } => key,
                };
                !key.starts_with(&prefix)
            });
            Arc::make_mut(&mut buf.overlay).retain(|key, _| !key.starts_with(&prefix));
            buf.recompute_bytes();
            before - buf.ops.len()
        };
        self.cache.lock_or_recover().remove_prefix(&prefix);
        dropped
    }
}

#[cfg(test)]
mod tests {
    use nodedb_types::Namespace;

    use super::*;

    fn key(collection: &str, k: &str) -> Vec<u8> {
        let mut key = collection.as_bytes().to_vec();
        key.push(0);
        key.extend_from_slice(k.as_bytes());
        key
    }

    #[test]
    fn forget_collection_drops_only_that_collection() {
        let state = KvLocalState::new(NonZeroUsize::new(8).expect("cap"));
        {
            let mut buf = state.write_buf.lock_or_recover();
            for (c, k) in [("a", "1"), ("a", "2"), ("b", "1")] {
                buf.ops.push(WriteOp::Put {
                    ns: Namespace::Kv,
                    key: key(c, k),
                    value: vec![1],
                });
                Arc::make_mut(&mut buf.overlay).insert(key(c, k), Some(vec![1]));
            }
            buf.ops.push(WriteOp::Delete {
                ns: Namespace::Kv,
                key: key("a", "3"),
            });
        }
        {
            let mut cache = state.cache.lock_or_recover();
            cache.put(key("a", "1"), vec![1]);
            cache.put(key("b", "1"), vec![1]);
        }

        assert_eq!(state.forget_collection("a"), 3);
        let buf = state.write_buf.lock_or_recover();
        assert_eq!(buf.ops.len(), 1);
        assert_eq!(buf.overlay.len(), 1);
        assert!(buf.overlay.contains_key(&key("b", "1")));
        let cache = state.cache.lock_or_recover();
        assert_eq!(cache.len(), 1);
        assert!(cache.peek(&key("b", "1")).is_some());
    }
}
