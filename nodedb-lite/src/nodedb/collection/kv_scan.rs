// SPDX-License-Identifier: Apache-2.0

//! KV reads over key ranges and expiry sweeps: range scan, cursor scan,
//! key listing, shape subscription, and eager expiry compaction.

use nodedb_types::Namespace;
use nodedb_types::error::{NodeDbError, NodeDbResult};

use super::super::{LockExt, NodeDbLite};
use super::kv::{KV_FLUSH_THRESHOLD, decode_value, is_expired, kv_key, split_kv_key};
use super::reserved::check_user_collection;
use crate::storage::engine::{StorageEngine, WriteOp};

impl<S: StorageEngine> NodeDbLite<S> {
    /// KV RANGE SCAN: ordered key scan with optional bounds and limit.
    ///
    /// Returns `(key, value)` pairs where `start <= key < end`, ordered by
    /// key in lexicographic byte order. Expired keys are skipped and lazily
    /// deleted.
    ///
    /// - `start = None` means scan from the beginning of the collection.
    /// - `end = None` means scan to the end of the collection.
    /// - `limit = None` means no cap on results.
    ///
    /// Flushes the write buffer before scanning so the KV store reflects all pending
    /// writes.
    pub async fn kv_range_scan(
        &self,
        collection: &str,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
        limit: Option<usize>,
    ) -> NodeDbResult<Vec<(Vec<u8>, Vec<u8>)>> {
        check_user_collection(collection)?;
        if let Some(pin) = self.pinned_read_scope(collection)? {
            return self
                .kv_range_scan_pinned(&pin, collection, start, end, limit)
                .await;
        }
        self.fts_state
            .commits
            .check_available()
            .map_err(NodeDbError::from)?;
        let order = crate::query::kv_ops::source::order(&self.kv_local, &self.fts_state.commits)
            .await
            .map_err(NodeDbError::from)?;
        self.kv_flush_ordered(std::sync::Arc::clone(&order)).await?;

        let (start_key, end_key) = range_bounds(collection, start, end);

        let entries = self
            .storage
            .scan_range_bounded(
                Namespace::Kv,
                start_key.as_deref(),
                end_key.as_deref(),
                limit.map(|l| l + 32), // over-fetch slightly to account for skipped expired keys
            )
            .await?;

        let mut results: Vec<(Vec<u8>, Vec<u8>)> =
            Vec::with_capacity(limit.unwrap_or(entries.len()).min(entries.len()));
        let mut expired_keys: Vec<Vec<u8>> = Vec::new();

        for (composite_key, raw_value) in entries {
            if let Some(limit) = limit
                && results.len() >= limit
            {
                break;
            }
            let Some((coll, user_key_bytes)) = split_kv_key(&composite_key) else {
                continue;
            };
            if coll != collection {
                break;
            }
            let Some((deadline, user_bytes)) = decode_value(&raw_value) else {
                continue;
            };
            if is_expired(deadline) {
                expired_keys.push(kv_key(collection, user_key_bytes));
                continue;
            }
            results.push((user_key_bytes.to_vec(), user_bytes.to_vec()));
        }

        // Lazy-delete expired keys discovered during scan. A read-only
        // database or a snapshot read reports them absent and keeps them.
        // A snapshot read saw an older commit, so a key can hold a live value now.
        if !expired_keys.is_empty()
            && !self.fts_state.commits.is_read_only()
            && !crate::storage::snapshot_scope::in_snapshot_scope()
        {
            let should_flush = {
                let mut guard = self.kv_local.write_buf.lock_or_recover();
                let buf = &mut *guard;
                let overlay = std::sync::Arc::make_mut(&mut buf.overlay);
                for rkey in &expired_keys {
                    overlay.insert(rkey.clone(), None);
                    buf.ops.push(WriteOp::Delete {
                        ns: Namespace::Kv,
                        key: rkey.clone(),
                    });
                }
                buf.ops.len() >= KV_FLUSH_THRESHOLD
            };
            // Evict expired keys from the cache.
            {
                let mut cache = self.kv_local.cache.lock_or_recover();
                for rkey in &expired_keys {
                    cache.pop(rkey);
                }
            }
            if should_flush {
                self.kv_flush_ordered(std::sync::Arc::clone(&order)).await?;
            }
        }

        Ok(results)
    }

    async fn kv_range_scan_pinned(
        &self,
        pin: &crate::storage::pinned_read::PinnedRead,
        collection: &str,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
        limit: Option<usize>,
    ) -> NodeDbResult<Vec<(Vec<u8>, Vec<u8>)>> {
        let (start_key, end_key) = range_bounds(collection, start, end);
        let overlay_entries = crate::query::kv_ops::overlay::overlay_in_range(
            pin.kv_overlay(),
            collection,
            start,
            end,
        );
        let fetch_limit = limit.map(|l| pinned_fetch_limit(l, overlay_entries.len()));
        let entries = self
            .storage
            .scan_range_bounded(
                Namespace::Kv,
                start_key.as_deref(),
                end_key.as_deref(),
                fetch_limit,
            )
            .await?;
        let mut results = crate::query::kv_ops::overlay::merge_overlay_entries(
            collection,
            entries,
            &overlay_entries,
        );
        if let Some(limit) = limit {
            results.truncate(limit);
        }
        Ok(results)
    }

    /// KV COMPACT EXPIRED: eagerly remove all expired keys in a collection.
    ///
    /// Flushes the write buffer, then scans all keys in the collection and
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
        self.kv_flush_ordered(std::sync::Arc::clone(&order)).await?;

        let col_prefix = {
            let mut p = collection.as_bytes().to_vec();
            p.push(0);
            p
        };

        let entries = self
            .storage
            .scan_range_bounded(Namespace::Kv, Some(&col_prefix), None, None)
            .await?;

        let now = crate::runtime::now_millis();
        let mut delete_ops: Vec<WriteOp> = Vec::new();

        for (composite_key, raw_value) in entries {
            let Some((coll, _user_key_bytes)) = split_kv_key(&composite_key) else {
                continue;
            };
            if coll != collection {
                break;
            }
            if let Some((deadline, _)) = decode_value(&raw_value)
                && deadline != 0
                && now >= deadline
            {
                // composite_key is the user-key (namespace byte
                // already stripped by scan_range_bounded). WriteOp
                // re-prepends the namespace byte via make_key internally.
                delete_ops.push(WriteOp::Delete {
                    ns: Namespace::Kv,
                    key: composite_key,
                });
            }
        }

        let count = delete_ops.len();
        if count > 0 {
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
                let _ = (delete_ops, order);
                return Err(crate::error::LiteError::EngineNotCompiled {
                    engine: "sql",
                    feature: "sql",
                }
                .into());
            }
        }

        Ok(count)
    }

    /// KV SCAN: iterate keys in sorted order starting from `cursor`.
    ///
    /// Returns up to `count` key-value pairs where key >= cursor (inclusive).
    /// Pass an empty cursor to start from the beginning of the collection.
    ///
    /// Flushes the write buffer first to ensure the KV store has all data, then
    /// uses the storage's B-tree range scan — O(log N + count).
    pub async fn kv_scan(
        &self,
        collection: &str,
        cursor: &str,
        count: usize,
    ) -> NodeDbResult<Vec<(String, Vec<u8>)>> {
        check_user_collection(collection)?;
        if let Some(pin) = self.pinned_read_scope(collection)? {
            return self.kv_scan_pinned(&pin, collection, cursor, count).await;
        }
        // Flush pending writes so storage is up to date.
        self.fts_state
            .commits
            .check_available()
            .map_err(NodeDbError::from)?;
        let order = crate::query::kv_ops::source::order(&self.kv_local, &self.fts_state.commits)
            .await
            .map_err(NodeDbError::from)?;
        self.kv_flush_ordered(std::sync::Arc::clone(&order)).await?;

        let start = kv_key(collection, cursor.as_bytes());
        let entries = self
            .storage
            .scan_range(Namespace::Kv, &start, count)
            .await?;

        let mut results = Vec::with_capacity(entries.len());
        for (composite_key, raw_value) in entries {
            let Some((coll, key_bytes)) = split_kv_key(&composite_key) else {
                continue;
            };
            if coll != collection {
                break;
            }
            let Some((deadline, user_bytes)) = decode_value(&raw_value) else {
                continue;
            };
            if is_expired(deadline) {
                continue;
            }
            if let Ok(key_str) = std::str::from_utf8(key_bytes) {
                results.push((key_str.to_string(), user_bytes.to_vec()));
            }
        }

        Ok(results)
    }

    async fn kv_scan_pinned(
        &self,
        pin: &crate::storage::pinned_read::PinnedRead,
        collection: &str,
        cursor: &str,
        count: usize,
    ) -> NodeDbResult<Vec<(String, Vec<u8>)>> {
        let overlay_entries = crate::query::kv_ops::overlay::overlay_in_range(
            pin.kv_overlay(),
            collection,
            Some(cursor.as_bytes()),
            None,
        );
        let fetch_limit = pinned_fetch_limit(count, overlay_entries.len());
        let start = kv_key(collection, cursor.as_bytes());
        let entries = self
            .storage
            .scan_range(Namespace::Kv, &start, fetch_limit)
            .await?;
        let merged = crate::query::kv_ops::overlay::merge_overlay_entries(
            collection,
            entries,
            &overlay_entries,
        );
        let mut results = Vec::with_capacity(count.min(merged.len()));
        for (key_bytes, user_bytes) in merged {
            if results.len() >= count {
                break;
            }
            if let Ok(key_str) = String::from_utf8(key_bytes) {
                results.push((key_str, user_bytes));
            }
        }
        Ok(results)
    }

    /// List all keys in a KV collection.
    pub async fn kv_keys(&self, collection: &str) -> NodeDbResult<Vec<String>> {
        check_user_collection(collection)?;
        if let Some(pin) = self.pinned_read_scope(collection)? {
            return self.kv_keys_pinned(&pin, collection).await;
        }
        // Flush pending writes first.
        self.fts_state
            .commits
            .check_available()
            .map_err(NodeDbError::from)?;
        let order = crate::query::kv_ops::source::order(&self.kv_local, &self.fts_state.commits)
            .await
            .map_err(NodeDbError::from)?;
        self.kv_flush_ordered(std::sync::Arc::clone(&order)).await?;

        let prefix = kv_key(collection, b"");
        let entries = self
            .storage
            .scan_range(Namespace::Kv, &prefix, usize::MAX)
            .await?;

        let mut keys = Vec::with_capacity(entries.len());
        for (composite_key, raw_value) in entries {
            let Some((coll, key_bytes)) = split_kv_key(&composite_key) else {
                continue;
            };
            if coll != collection {
                break;
            }
            // Skip expired keys.
            if let Some((deadline, _)) = decode_value(&raw_value) {
                if is_expired(deadline) {
                    continue;
                }
            } else {
                continue;
            }
            if let Ok(key_str) = std::str::from_utf8(key_bytes) {
                keys.push(key_str.to_string());
            }
        }
        Ok(keys)
    }

    fn pinned_read_scope(
        &self,
        collection: &str,
    ) -> NodeDbResult<Option<crate::storage::pinned_read::SharedPin>> {
        let Some(pin) = crate::storage::snapshot_scope::scoped_pin() else {
            return Ok(None);
        };
        pin.check_collection(collection)
            .map_err(NodeDbError::from)?;
        self.fts_state
            .commits
            .check_readable()
            .map_err(NodeDbError::from)?;
        Ok(Some(pin))
    }

    async fn kv_keys_pinned(
        &self,
        pin: &crate::storage::pinned_read::PinnedRead,
        collection: &str,
    ) -> NodeDbResult<Vec<String>> {
        let overlay_entries = crate::query::kv_ops::overlay::overlay_in_range(
            pin.kv_overlay(),
            collection,
            None,
            None,
        );
        let prefix = kv_key(collection, b"");
        let entries = self
            .storage
            .scan_range(Namespace::Kv, &prefix, usize::MAX)
            .await?;
        let merged = crate::query::kv_ops::overlay::merge_overlay_entries(
            collection,
            entries,
            &overlay_entries,
        );
        Ok(merged
            .into_iter()
            .filter_map(|(key_bytes, _)| String::from_utf8(key_bytes).ok())
            .collect())
    }

    /// Subscribe to a subset of KV keys matching a pattern.
    pub async fn kv_subscribe_shape(
        &self,
        collection: &str,
        key_pattern: &str,
    ) -> NodeDbResult<Vec<String>> {
        let all_keys = self.kv_keys(collection).await?;
        let matched: Vec<String> = all_keys
            .into_iter()
            .filter(|k| glob_matches(key_pattern, k))
            .collect();
        Ok(matched)
    }
}

/// Simple glob matching for shape subscriptions.
fn glob_matches(pattern: &str, input: &str) -> bool {
    let pat = pattern.as_bytes();
    let inp = input.as_bytes();
    let mut pi = 0;
    let mut ii = 0;
    let mut star_pi = usize::MAX;
    let mut star_ii = 0;

    while ii < inp.len() {
        if pi < pat.len() && (pat[pi] == b'?' || pat[pi] == inp[ii]) {
            pi += 1;
            ii += 1;
        } else if pi < pat.len() && pat[pi] == b'*' {
            star_pi = pi;
            star_ii = ii;
            pi += 1;
        } else if star_pi != usize::MAX {
            pi = star_pi + 1;
            star_ii += 1;
            ii = star_ii;
        } else {
            return false;
        }
    }

    while pi < pat.len() && pat[pi] == b'*' {
        pi += 1;
    }

    pi == pat.len()
}

fn pinned_fetch_limit(target: usize, overlay_len: usize) -> usize {
    if target == 0 {
        0
    } else {
        target.saturating_add(overlay_len).saturating_add(32)
    }
}

fn range_bounds(
    collection: &str,
    start: Option<&[u8]>,
    end: Option<&[u8]>,
) -> (Option<Vec<u8>>, Option<Vec<u8>>) {
    let mut col_prefix = collection.as_bytes().to_vec();
    col_prefix.push(0);
    let start_key = Some(match start {
        Some(s) => {
            let mut k = col_prefix.clone();
            k.extend_from_slice(s);
            k
        }
        None => col_prefix.clone(),
    });
    let end_key = end.map(|e| {
        let mut k = col_prefix;
        k.extend_from_slice(e);
        k
    });
    (start_key, end_key)
}
