//! KV collection operations for Lite.
//!
//! KV values live in `Namespace::Kv` and never touch Loro.
//! Sync-enabled writes commit source rows, indexes, and outbound records in one durable batch.
//! Sync-disabled writes retain the memory buffer and read overlay until flush or threshold.
//!
//! ## Value encoding
//!
//! Every value stored in the KV store is prefixed by an 8-byte little-endian
//! u64 representing the expiry deadline in milliseconds since the Unix epoch.
//! A value of `0` means no expiry. This prefix is transparent to callers —
//! all public methods encode/decode it automatically.

use nodedb_types::Namespace;
use nodedb_types::error::{NodeDbError, NodeDbResult};

use super::super::{LockExt, NodeDbLite};
use super::reserved::check_user_collection;
use crate::storage::engine::{StorageEngine, WriteOp};

/// Flush the write buffer when it reaches this many operations.
pub(super) const KV_FLUSH_THRESHOLD: usize = 1024;

pub(super) use crate::query::kv_ops::reads::{
    decode_value, encode_value, is_expired, kv_key, split_kv_key,
};

impl<S: StorageEngine> NodeDbLite<S> {
    /// KV PUT: store a key-value pair with no expiry.
    ///
    /// Sync-enabled writes commit before returning. Sync-disabled writes buffer until flush or threshold.
    pub async fn kv_put(&self, collection: &str, key: &str, value: &[u8]) -> NodeDbResult<()> {
        self.kv_put_with_deadline(collection, key, value, 0).await
    }

    /// KV PUT WITH TTL: store a key-value pair that expires after `ttl_ms` ms.
    ///
    /// After `ttl_ms` milliseconds, `kv_get` will return `None` for this key
    /// and lazy-delete it. The deadline survives a database reopen.
    pub async fn kv_put_with_ttl(
        &self,
        collection: &str,
        key: &str,
        value: &[u8],
        ttl_ms: u64,
    ) -> NodeDbResult<()> {
        let deadline = crate::runtime::now_millis().saturating_add(ttl_ms);
        self.kv_put_with_deadline(collection, key, value, deadline)
            .await
    }

    /// Internal: write a key with an explicit deadline (0 = no expiry).
    ///
    /// The write-order lease survives cancellation after durable handoff.
    async fn kv_put_with_deadline(
        &self,
        collection: &str,
        key: &str,
        value: &[u8],
        deadline_ms: u64,
    ) -> NodeDbResult<()> {
        check_user_collection(collection)?;
        self.kv_check_pressure(crate::nodedb::core::kv_local::kv_encoded_put_bytes(
            collection,
            key,
            value.len(),
        ))?;
        self.fts_state
            .commits
            .check_writable("kv_put")
            .map_err(NodeDbError::from)?;
        let order = crate::query::kv_ops::source::order(&self.kv_local, &self.fts_state.commits)
            .await
            .map_err(NodeDbError::from)?;
        #[cfg(all(not(target_arch = "wasm32"), feature = "sql"))]
        if self.kv_outbound.is_some() {
            self.kv_flush_ordered(std::sync::Arc::clone(&order)).await?;
            self.admit_kv_put(collection, key, value).await?;
            return self
                .kv_source_commit(
                    vec![WriteOp::Put {
                        ns: Namespace::Kv,
                        key: kv_key(collection, key.as_bytes()),
                        value: encode_value(deadline_ms, value),
                    }],
                    order,
                    true,
                )
                .await;
        }
        #[cfg(feature = "sql")]
        if self.kv_local.is_indexed(collection) {
            self.kv_flush_ordered(std::sync::Arc::clone(&order)).await?;
            self.admit_kv_put(collection, key, value).await?;
            return self
                .kv_source_commit(
                    vec![WriteOp::Put {
                        ns: Namespace::Kv,
                        key: kv_key(collection, key.as_bytes()),
                        value: encode_value(deadline_ms, value),
                    }],
                    order,
                    true,
                )
                .await;
        }
        // Re-check under `order` with exact buffered (ops + overlay) growth to
        // prevent concurrent writers from racing past the KV budget.
        self.kv_check_pressure(crate::nodedb::core::kv_local::kv_buffered_put_bytes(
            collection,
            key,
            value.len(),
        ))?;
        #[cfg(feature = "sql")]
        self.admit_kv_put(collection, key, value).await?;
        self.kv_buffer_put(collection, key, value, deadline_ms, order)
            .await
    }

    /// Refuse a KV write while the global or KV memory budget is at Emergency pressure,
    /// or when `incoming_bytes` plus un-evictable KV memory exceeds the KV budget.
    ///
    /// If `EngineId::Kv` is at Emergency pressure because of evictable read-cache
    /// entries, evict LRU cache entries below 80% of the KV budget first. Only
    /// un-evictable KV memory (the write buffer), an oversized write, or global
    /// Emergency pressure rejects the write.
    pub(super) fn kv_check_pressure(&self, incoming_bytes: usize) -> NodeDbResult<()> {
        self.sync_kv_memory_charge();
        let budget = self.kv_local.kv_budget_bytes();
        let write_buf_bytes = self.kv_local.write_buf_bytes();
        // Fail fast before evicting the read cache: eviction cannot shrink
        // un-evictable write-buffer bytes plus the incoming write.
        if budget > 0 && write_buf_bytes.saturating_add(incoming_bytes) > budget {
            return Err(crate::error::LiteError::Backpressure {
                detail: format!(
                    "KV write rejected: kv memory budget ({budget} bytes) would be exceeded at Emergency pressure"
                ),
            }
            .into());
        }
        let cache_bytes = self.kv_local.cache_bytes();
        let emergency_threshold = budget.saturating_mul(95) / 100;
        let would_breach = budget > 0
            && write_buf_bytes
                .saturating_add(cache_bytes)
                .saturating_add(incoming_bytes)
                >= emergency_threshold;
        if self.governor.engine_pressure(nodedb_mem::EngineId::Kv)
            == nodedb_mem::PressureLevel::Emergency
            || would_breach
        {
            let target = budget.saturating_mul(80) / 100;
            let cache_target =
                target.saturating_sub(write_buf_bytes.saturating_add(incoming_bytes));
            let freed = self
                .kv_local
                .cache
                .lock_or_recover()
                .evict_to_bytes(cache_target);
            if freed > 0 {
                self.sync_kv_memory_charge();
            }
        }
        self.check_pressure(&[nodedb_mem::EngineId::Kv], "KV write")
    }

    /// Buffer a put of `value` at `key` with the expiry `deadline_ms`.
    /// Records nothing for sync.
    pub(super) async fn kv_buffer_put(
        &self,
        collection: &str,
        key: &str,
        value: &[u8],
        deadline_ms: u64,
        order: crate::query::kv_ops::source::WriteOrderLease,
    ) -> NodeDbResult<()> {
        let _source =
            crate::query::kv_ops::source::write_gate(&self.kv_local, &self.fts_state.commits)
                .await
                .map_err(NodeDbError::from)?;
        let rkey = kv_key(collection, key.as_bytes());
        let encoded = encode_value(deadline_ms, value);

        // Scope all mutex work so no guard is live at the await point.
        let budget = self.kv_local.kv_budget_bytes();
        let flush_byte_limit = budget.saturating_mul(3) / 4;
        let should_flush = {
            let mut buf = self.kv_local.write_buf.lock_or_recover();
            buf.record_put(rkey.clone(), encoded);
            buf.ops.len() >= KV_FLUSH_THRESHOLD
                || (budget > 0 && buf.total_bytes() >= flush_byte_limit)
        };

        // Invalidate any cached value for this key so subsequent reads go to storage.
        {
            self.kv_local.cache.lock_or_recover().pop(&rkey);
        }
        self.sync_kv_memory_charge();

        self.fts_state.commits.snapshots.bump_source_seq();
        drop(_source);
        if should_flush {
            self.kv_flush_ordered(order).await?;
        }

        Ok(())
    }

    /// KV GET: retrieve a value by key.
    ///
    /// Returns `None` for missing or expired keys. Expired keys are lazily
    /// deleted from storage on read.
    ///
    /// Checks the in-memory write buffer first (for uncommitted writes),
    /// then falls through to the KV store.
    pub async fn kv_get(&self, collection: &str, key: &str) -> NodeDbResult<Option<Vec<u8>>> {
        check_user_collection(collection)?;
        let pin = crate::storage::snapshot_scope::scoped_pin();
        if let Some(pin) = &pin {
            pin.check_collection(collection)
                .map_err(NodeDbError::from)?;
        }
        self.fts_state
            .commits
            .check_readable()
            .map_err(NodeDbError::from)?;
        let _source = if pin.is_none() {
            let guard = tokio::select! {
                error = self.fts_state.commits.fenced() => return Err(NodeDbError::from(error)),
                guard = std::sync::Arc::clone(&self.kv_local.source_gate).read_owned() => guard,
            };
            self.fts_state
                .commits
                .check_readable()
                .map_err(NodeDbError::from)?;
            Some(guard)
        } else {
            None
        };
        let rkey = kv_key(collection, key.as_bytes());

        // Always acquire the write-buffer lock to check the overlay first outside
        // a snapshot scope. Inside a snapshot scope, read the frozen overlay
        // captured with the pin.
        let overlay_result: Option<Option<Vec<u8>>> = if let Some(pin) = &pin {
            crate::query::kv_ops::overlay::decode_overlay_entry(pin.kv_overlay().get(&rkey))
        } else {
            let buf = self.kv_local.write_buf.lock_or_recover();
            crate::query::kv_ops::overlay::decode_overlay_entry(buf.overlay.get(&rkey))
        };
        if let Some(result) = overlay_result {
            return Ok(result);
        }

        // Cache check: look up the composite key before hitting storage.
        // Guard scoped to the block; no await inside.
        // The cache holds the latest commit's value. A snapshot read reads its own commit.
        let cache_result: Option<Option<Vec<u8>>> = if pin.is_some() {
            None
        } else {
            let mut cache = self.kv_local.cache.lock_or_recover();
            if let Some(encoded) = cache.get(&rkey) {
                match decode_value(encoded) {
                    Some((deadline, user_bytes)) if !is_expired(deadline) => {
                        Some(Some(user_bytes.to_vec()))
                    }
                    _ => {
                        cache.pop(&rkey);
                        None
                    }
                }
            } else {
                None
            }
        };
        if let Some(result) = cache_result {
            return Ok(result);
        }

        // Fall through to storage.
        let stored = self.storage.get(Namespace::Kv, &rkey).await?;

        match stored {
            None => Ok(None),
            Some(raw) => {
                let decoded = decode_value(&raw);
                match decoded {
                    None => Ok(None),
                    Some((deadline, user_bytes)) => {
                        if is_expired(deadline) {
                            // Lazy expiration: schedule a delete. A read-only
                            // database or a snapshot read reports the key absent
                            // and keeps it. A snapshot read saw an older commit,
                            // so the key can hold a live value now.
                            drop(_source);
                            if !self.fts_state.commits.is_read_only() && pin.is_none() {
                                self.kv_lazy_delete(rkey).await?;
                            }
                            Ok(None)
                        } else {
                            let result = user_bytes.to_vec();
                            // Populate cache with the raw encoded bytes before returning.
                            // A snapshot read leaves the cache alone: it holds the latest commit.
                            // Guard scoped to block; no await follows inside this branch.
                            if pin.is_none() {
                                let byte_limit = self
                                    .kv_local
                                    .cache_byte_limit()
                                    .saturating_sub(self.kv_local.write_buf_bytes());
                                let inserted = self
                                    .kv_local
                                    .cache
                                    .lock_or_recover()
                                    .put_bounded(rkey, raw, byte_limit);
                                if inserted {
                                    self.sync_kv_memory_charge();
                                }
                            }
                            Ok(Some(result))
                        }
                    }
                }
            }
        }
    }

    /// Internal: queue a lazy delete for an expired key.
    async fn kv_lazy_delete(&self, rkey: Vec<u8>) -> NodeDbResult<()> {
        let order = crate::query::kv_ops::source::order(&self.kv_local, &self.fts_state.commits)
            .await
            .map_err(NodeDbError::from)?;
        let _source =
            crate::query::kv_ops::source::write_gate(&self.kv_local, &self.fts_state.commits)
                .await
                .map_err(NodeDbError::from)?;
        self.fts_state
            .commits
            .check_available()
            .map_err(NodeDbError::from)?;
        let buffered = self
            .kv_local
            .write_buf
            .lock_or_recover()
            .overlay
            .get(&rkey)
            .cloned();
        let stored = match buffered {
            Some(entry) => entry,
            None => self
                .storage
                .get(Namespace::Kv, &rkey)
                .await
                .map_err(NodeDbError::from)?,
        };
        if !stored
            .as_deref()
            .and_then(decode_value)
            .is_some_and(|(deadline, _)| is_expired(deadline))
        {
            return Ok(());
        }
        let should_flush = {
            let mut buf = self.kv_local.write_buf.lock_or_recover();
            buf.record_delete(rkey.clone());
            buf.ops.len() >= KV_FLUSH_THRESHOLD
        };
        // Evict the expired entry so future reads don't serve stale data.
        {
            self.kv_local.cache.lock_or_recover().pop(&rkey);
        }
        self.sync_kv_memory_charge();
        drop(_source);
        if should_flush {
            self.kv_flush_ordered(order).await?;
        }
        Ok(())
    }

    /// KV DELETE: remove a key.
    ///
    /// Returns `true` when a live value was present and removed, `false` when
    /// the key was absent (or already expired) — mirroring `HashMap::remove`.
    ///
    /// The delete is recorded for sync even when the key is absent here,
    /// because Origin can hold the key when this replica does not.
    pub async fn kv_delete(&self, collection: &str, key: &str) -> NodeDbResult<bool> {
        check_user_collection(collection)?;
        self.fts_state
            .commits
            .check_writable("kv_delete")
            .map_err(NodeDbError::from)?;
        let order = crate::query::kv_ops::source::order(&self.kv_local, &self.fts_state.commits)
            .await
            .map_err(NodeDbError::from)?;
        // Capture prior presence so the returned bool means "a live value was
        // removed" rather than an unconditional `true`.
        #[cfg(feature = "sql")]
        let existed = self.kv_live_entry(collection, key).await?.0.is_some();
        #[cfg(not(feature = "sql"))]
        let existed = self.kv_get(collection, key).await?.is_some();
        let rkey = kv_key(collection, key.as_bytes());
        #[cfg(all(not(target_arch = "wasm32"), feature = "sql"))]
        if self.kv_outbound.is_some() {
            self.kv_flush_ordered(std::sync::Arc::clone(&order)).await?;
            self.admit_kv_delete(collection, key).await?;
            self.kv_source_commit(
                vec![WriteOp::Delete {
                    ns: Namespace::Kv,
                    key: rkey,
                }],
                order,
                false,
            )
            .await?;
            return Ok(existed);
        }
        #[cfg(feature = "sql")]
        self.admit_kv_delete(collection, key).await?;
        let _source =
            crate::query::kv_ops::source::write_gate(&self.kv_local, &self.fts_state.commits)
                .await
                .map_err(NodeDbError::from)?;

        let should_flush = {
            let mut buf = self.kv_local.write_buf.lock_or_recover();
            buf.record_delete(rkey.clone());
            buf.ops.len() >= KV_FLUSH_THRESHOLD
        };

        // Invalidate the cache so subsequent reads don't return stale data.
        {
            self.kv_local.cache.lock_or_recover().pop(&rkey);
        }
        self.sync_kv_memory_charge();

        self.fts_state.commits.snapshots.bump_source_seq();
        drop(_source);
        if should_flush {
            self.kv_flush_ordered(order).await?;
        }

        Ok(existed)
    }

    /// Flush buffered KV writes to storage as a single transaction.
    /// Returns the number of writes flushed.
    pub async fn kv_flush(&self) -> NodeDbResult<usize> {
        self.fts_state
            .commits
            .check_writable("kv_flush")
            .map_err(NodeDbError::from)?;
        let order = crate::query::kv_ops::source::order(&self.kv_local, &self.fts_state.commits)
            .await
            .map_err(NodeDbError::from)?;
        self.kv_flush_ordered(order).await
    }

    pub(in crate::nodedb) async fn kv_flush_ordered(
        &self,
        order: crate::query::kv_ops::source::WriteOrderLease,
    ) -> NodeDbResult<usize> {
        #[cfg(feature = "sql")]
        {
            let flushed = crate::query::kv_ops::source::flush_engine(&self.query_engine, order)
                .await
                .map_err(NodeDbError::from)?;
            self.sync_kv_memory_charge();
            Ok(flushed)
        }
        #[cfg(not(feature = "sql"))]
        {
            let _ = order;
            Ok(0)
        }
    }

    /// Internal: flush the write buffer to storage.
    /// `pub(in crate::nodedb)` so the global `flush()` can drain the KV buffer.
    pub(in crate::nodedb) async fn kv_flush_inner(&self) -> NodeDbResult<usize> {
        let order = crate::query::kv_ops::source::order(&self.kv_local, &self.fts_state.commits)
            .await
            .map_err(NodeDbError::from)?;
        self.kv_flush_ordered(order).await
    }
}

#[cfg(test)]
#[path = "kv_tests.rs"]
mod tests;

#[cfg(all(test, feature = "sql"))]
#[path = "kv_snapshot_tests.rs"]
mod snapshot_tests;
