// SPDX-License-Identifier: Apache-2.0

//! Bounded-batch KV TTL expiration and incremental all-collection sweep.

use nodedb_types::Namespace;
use nodedb_types::error::{NodeDbError, NodeDbResult};

use super::super::{LockExt, NodeDbLite};
use super::kv::{decode_value, split_kv_key};
use super::reserved::check_user_collection;
use crate::storage::engine::{StorageEngine, WriteOp};

/// Default maximum KV entries scanned per expiration sweep batch.
pub(crate) const DEFAULT_KV_TTL_SWEEP_BATCH: usize = 512;

/// Exclusive upper bound immediately after all keys starting with `prefix`.
/// Returns `None` when every byte in `prefix` is `0xFF`.
fn prefix_end(prefix: &[u8]) -> Option<Vec<u8>> {
    let mut end = prefix.to_vec();
    while let Some(last) = end.pop() {
        if last < 0xFF {
            end.push(last + 1);
            return Some(end);
        }
    }
    None
}

impl<S: StorageEngine> NodeDbLite<S> {
    /// KV COMPACT EXPIRED: eagerly remove all expired keys in a collection.
    ///
    /// Flushes the write buffer, then scans keys in bounded batches and
    /// deletes any whose TTL deadline has passed. Returns the count of keys
    /// removed.
    pub async fn kv_compact_expired(&self, collection: &str) -> NodeDbResult<usize> {
        check_user_collection(collection)?;
        self.fts_state
            .commits
            .check_writable("kv_compact_expired")
            .map_err(NodeDbError::from)?;
        let order = crate::query::kv_ops::source::order(&self.kv_local, &self.fts_state.commits)
            .await
            .map_err(NodeDbError::from)?;
        self.kv_flush_ordered(order).await?;

        let mut total = 0usize;
        let mut cursor: Option<Vec<u8>> = None;
        loop {
            let (removed, next) = self
                .kv_compact_expired_batch(collection, cursor.as_deref(), DEFAULT_KV_TTL_SWEEP_BATCH)
                .await?;
            total = total.saturating_add(removed);
            match next {
                Some(next_cursor) => cursor = Some(next_cursor),
                None => break,
            }
        }
        Ok(total)
    }

    /// Remove expired keys in `collection` starting from `cursor`, scanning at
    /// most `batch_size` entries. Returns `(deleted_count, next_cursor)`.
    ///
    /// `next_cursor` is `None` when the collection slice has been exhausted.
    pub async fn kv_compact_expired_batch(
        &self,
        collection: &str,
        cursor: Option<&[u8]>,
        batch_size: usize,
    ) -> NodeDbResult<(usize, Option<Vec<u8>>)> {
        check_user_collection(collection)?;
        self.fts_state
            .commits
            .check_writable("kv_compact_expired_batch")
            .map_err(NodeDbError::from)?;
        if batch_size == 0 {
            return Err(NodeDbError::config("batch_size must be at least 1"));
        }

        let col_prefix = {
            let mut p = collection.as_bytes().to_vec();
            p.push(0);
            p
        };
        let col_end = prefix_end(&col_prefix);
        let start_key = cursor.unwrap_or(&col_prefix);

        let entries = self
            .storage
            .scan_range_bounded(
                Namespace::Kv,
                Some(start_key),
                col_end.as_deref(),
                Some(batch_size),
            )
            .await?;

        let next_cursor = if entries.len() == batch_size {
            entries.last().map(|(k, _)| {
                let mut next = k.clone();
                next.push(0);
                next
            })
        } else {
            None
        };

        let now = crate::runtime::now_millis();
        let expired_keys: Vec<Vec<u8>> = entries
            .into_iter()
            .filter_map(|(composite_key, raw_value)| {
                let (coll, _) = split_kv_key(&composite_key)?;
                if coll != collection {
                    return None;
                }
                let (deadline, _) = decode_value(&raw_value)?;
                (deadline != 0 && now >= deadline).then_some(composite_key)
            })
            .collect();

        let count = self.commit_expired_kv_deletes(expired_keys).await?;
        Ok((count, next_cursor))
    }

    /// Incrementally sweep expired keys across all collections starting at
    /// `cursor`, scanning at most `batch_size` entries.
    pub(crate) async fn kv_sweep_expired_step(
        &self,
        cursor: Option<&[u8]>,
        batch_size: usize,
    ) -> NodeDbResult<(usize, Option<Vec<u8>>)> {
        if batch_size == 0 || self.fts_state.commits.is_read_only() {
            return Ok((0, None));
        }
        let entries = self
            .storage
            .scan_range_bounded(Namespace::Kv, cursor, None, Some(batch_size))
            .await?;
        let next_cursor = if entries.len() == batch_size {
            entries.last().map(|(k, _)| {
                let mut next = k.clone();
                next.push(0);
                next
            })
        } else {
            None
        };
        let now = crate::runtime::now_millis();
        let expired_keys: Vec<Vec<u8>> = entries
            .into_iter()
            .filter_map(|(composite_key, raw_value)| {
                let (deadline, _) = decode_value(&raw_value)?;
                (deadline != 0 && now >= deadline).then_some(composite_key)
            })
            .collect();

        let count = self.commit_expired_kv_deletes(expired_keys).await?;
        Ok((count, next_cursor))
    }

    /// Delete `expired_keys`, skipping any key currently shadowed in the write
    /// buffer overlay so a freshly overwritten live value is never removed.
    async fn commit_expired_kv_deletes(&self, expired_keys: Vec<Vec<u8>>) -> NodeDbResult<usize> {
        if expired_keys.is_empty() {
            return Ok(0);
        }
        let order = crate::query::kv_ops::source::order(&self.kv_local, &self.fts_state.commits)
            .await
            .map_err(NodeDbError::from)?;

        let delete_keys: Vec<Vec<u8>> = {
            let buf = self.kv_local.write_buf.lock_or_recover();
            expired_keys
                .into_iter()
                .filter(|k| !buf.overlay.contains_key(k))
                .collect()
        };
        let count = delete_keys.len();
        if count == 0 {
            return Ok(0);
        }
        let delete_ops: Vec<WriteOp> = delete_keys
            .iter()
            .map(|k| WriteOp::Delete {
                ns: Namespace::Kv,
                key: k.clone(),
            })
            .collect();

        #[cfg(feature = "sql")]
        {
            let source = crate::query::kv_ops::source::engine_source(&self.query_engine);
            #[cfg(not(target_arch = "wasm32"))]
            let source = {
                let mut source = source;
                source.queue = None;
                source
            };
            source
                .commit(delete_ops, order, None, false, 0)
                .await
                .map_err(NodeDbError::from)?;
        }
        #[cfg(not(feature = "sql"))]
        {
            let _order = order;
            self.storage
                .batch_write(&delete_ops)
                .await
                .map_err(NodeDbError::from)?;
        }

        {
            let mut cache = self.kv_local.cache.lock_or_recover();
            for key in &delete_keys {
                cache.pop(key);
            }
        }
        self.sync_kv_memory_charge();
        Ok(count)
    }
}
