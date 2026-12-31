// SPDX-License-Identifier: Apache-2.0
//! KV source writes and outbound records share one durable receipt.

#[cfg(not(target_arch = "wasm32"))]
use super::reads::{decode_value, is_expired, split_kv_key};
use crate::engine::fts::critical::CriticalCommits;
use crate::engine::sparse_vector::clear::PreparedSparseClear;
use crate::error::LiteError;
use crate::index::durable::PreparedDurableRows;
use crate::index::{IndexCatalog, IndexEngine};
use crate::nodedb::KvLocalState;
use crate::nodedb::LockExt;
use crate::storage::engine::{StorageEngine, WriteOp};
use crate::storage::publish_hook::CommitId;
use crate::storage::publish_notes::PublishNotes;
use crate::storage::source_commit::{OwnedPreparedSource, PreparedSourcePublication};
use nodedb_types::Namespace;
use std::sync::Arc;
use tokio::sync::OwnedMutexGuard;

pub(crate) type WriteOrderLease = Arc<OwnedMutexGuard<()>>;
tokio::task_local! { pub(crate) static WRITE_ORDER: WriteOrderLease; }

pub(crate) async fn order(
    local: &KvLocalState,
    registry: &CriticalCommits,
) -> Result<WriteOrderLease, LiteError> {
    registry.check_available()?;
    if let Ok(lease) = WRITE_ORDER.try_with(Arc::clone) {
        return Ok(lease);
    }
    // An open block on this task holds the lock, so the wait never ends.
    if local.block_driver.is_caller() {
        return Err(crate::error::TxnError::WriteOutsideBlock.into());
    }
    block_order(local, registry).await
}

/// The write-order lock for a transaction block, taken at the block's first write.
///
/// It comes before every other lock the block holds, as it comes first for
/// every ordered KV write.
pub(crate) async fn block_order(
    local: &KvLocalState,
    registry: &CriticalCommits,
) -> Result<WriteOrderLease, LiteError> {
    registry.check_available()?;
    let guard = tokio::select! {
        error = registry.unavailable() => return Err(error),
        guard = Arc::clone(&local.write_order).lock_owned() => guard,
    };
    registry.check_available()?;
    Ok(Arc::new(guard))
}

/// Admit one buffered KV write. A read-only database refuses here.
pub(crate) async fn write_gate(
    local: &KvLocalState,
    registry: &CriticalCommits,
) -> Result<tokio::sync::OwnedRwLockWriteGuard<()>, LiteError> {
    registry.check_writable("kv write")?;
    let guard = tokio::select! {
        error = registry.unavailable() => return Err(error),
        guard = Arc::clone(&local.source_gate).write_owned() => guard,
    };
    registry.check_available()?;
    Ok(guard)
}

#[cfg(feature = "sql")]
pub(crate) async fn ordered<S, F>(
    engine: &crate::query::engine::LiteQueryEngine<S>,
    write: F,
) -> Result<nodedb_types::result::QueryResult, LiteError>
where
    S: StorageEngine,
    F: std::future::Future<Output = Result<nodedb_types::result::QueryResult, LiteError>>,
{
    engine.fts_state.commits.check_available()?;
    if WRITE_ORDER.try_with(|_| ()).is_ok() {
        return write.await;
    }
    let lease = order(&engine.kv_local, &engine.fts_state.commits).await?;
    flush_engine(engine, Arc::clone(&lease)).await?;
    WRITE_ORDER.scope(lease, write).await
}

/// The in-memory changes a committed KV batch publishes.
pub(crate) struct KvPublication {
    local: Arc<KvLocalState>,
    indexes: Arc<IndexCatalog>,
    rows: PreparedDurableRows,
    keys: Vec<Vec<u8>>,
    sorted_names: Vec<String>,
    buffered: usize,
}
impl PreparedSourcePublication for KvPublication {
    /// The flushed buffer prefix and overlay drop after the gate.
    fn expose(self, _commit: CommitId) -> PublishNotes {
        let mut notes = PublishNotes::new();
        self.indexes.publish_durable_rows(self.rows);
        self.indexes.forget_sorted(&self.sorted_names);
        if self.buffered > 0 {
            let mut guard = self.local.write_buf.lock_or_recover();
            let buffer = &mut *guard;
            let flushed_len = self.buffered.min(buffer.ops.len());
            let kept = buffer.ops.split_off(flushed_len);
            let flushed = std::mem::replace(&mut buffer.ops, kept);
            let new_overlay = if buffer.ops.is_empty() {
                Arc::new(std::collections::HashMap::new())
            } else {
                let mut overlay = std::collections::HashMap::with_capacity(buffer.ops.len());
                for op in &buffer.ops {
                    match op {
                        WriteOp::Put { key, value, .. } => {
                            overlay.insert(key.clone(), Some(value.clone()));
                        }
                        WriteOp::Delete { key, .. } => {
                            overlay.insert(key.clone(), None);
                        }
                    }
                }
                Arc::new(overlay)
            };
            let old_overlay = std::mem::replace(&mut buffer.overlay, new_overlay);
            buffer.recompute_bytes();
            drop(guard);
            notes.defer_drop((flushed, old_overlay));
        }
        let mut cache = self.local.cache.lock_or_recover();
        for key in &self.keys {
            cache.pop(key);
        }
        drop(cache);
        notes.defer_drop(self.keys);
        notes
    }
    fn abort(self, error: LiteError) -> LiteError {
        error
    }
    fn abandon(self) {}
}

pub(crate) struct KvSource<S: StorageEngine> {
    pub(crate) storage: Arc<S>,
    pub(crate) local: Arc<KvLocalState>,
    pub(crate) indexes: Arc<IndexCatalog>,
    pub(crate) registry: Arc<CriticalCommits>,
    #[cfg(not(target_arch = "wasm32"))]
    pub(crate) queue: Option<Arc<crate::sync::KvOutbound<S>>>,
}

/// A KV truncate: the collection whose sorted indexes leave, and the clear
/// of its sparse entries, which commits in the truncate's batch.
pub(crate) struct KvTruncate<'a> {
    pub(crate) collection: &'a str,
    pub(crate) sparse: PreparedSparseClear,
}

/// A KV source change prepared under its locks, before its storage batch.
pub(crate) struct PreparedKv<S: StorageEngine> {
    pub(crate) storage: Arc<S>,
    pub(crate) registry: Arc<CriticalCommits>,
    pub(crate) writes: Vec<WriteOp>,
    pub(crate) publication: KvPublication,
    #[cfg(not(target_arch = "wasm32"))]
    pub(crate) queues: Vec<crate::sync::outbound::durable_queue::PreparedQueueBatch<S>>,
}

impl<S: StorageEngine> KvSource<S> {
    pub(crate) async fn commit(
        self,
        writes: Vec<WriteOp>,
        order: WriteOrderLease,
        truncate: Option<KvTruncate<'_>>,
        raw_puts: bool,
        buffered: usize,
    ) -> Result<(), LiteError> {
        let registry = Arc::clone(&self.registry);
        let indexes = Arc::clone(&self.indexes);
        registry.check_available()?;
        if writes.is_empty() && truncate.is_none() {
            return Ok(());
        }
        let source_guard = write_gate(&self.local, &registry).await?;
        let ddl = if truncate.is_some() {
            None
        } else {
            Some(tokio::select! {
                error = registry.unavailable() => return Err(error),
                guard = Arc::clone(&indexes.durable_ddl).read_owned() => guard,
            })
        };
        let exclusive = if truncate.is_some() {
            Some(tokio::select! {
                error = registry.unavailable() => return Err(error),
                guard = Arc::clone(&indexes.durable_ddl).write_owned() => guard,
            })
        } else {
            None
        };
        let rows_guard = tokio::select! {
            error = registry.unavailable() => return Err(error),
            guard = Arc::clone(&indexes.durable_rows).lock_owned() => guard,
        };
        registry.check_available()?;
        let prepared = self
            .prepare_locked(
                writes,
                truncate.as_ref().map(|truncate| truncate.collection),
                raw_puts,
                buffered,
            )
            .await?;
        let mut writes = prepared.writes;
        let sparse = truncate.map(|mut truncate| {
            writes.extend(truncate.sparse.take_writes());
            truncate.sparse
        });
        OwnedPreparedSource {
            storage: prepared.storage,
            registry: prepared.registry,
            writes,
            publication: (prepared.publication, sparse),
            #[cfg(not(target_arch = "wasm32"))]
            queues: prepared.queues,
            guards: vec![
                Box::new(order),
                Box::new(ddl),
                Box::new(exclusive),
                Box::new(rows_guard),
                Box::new(source_guard),
            ],
        }
        .execute()
        .await
    }

    /// Prepare `writes` into their storage batch and publication.
    ///
    /// The caller holds the write-order lock, the source gate, the DDL guard
    /// and the index row lock until the batch resolves.
    pub(crate) async fn prepare_locked(
        self,
        writes: Vec<WriteOp>,
        truncate: Option<&str>,
        raw_puts: bool,
        buffered: usize,
    ) -> Result<PreparedKv<S>, LiteError> {
        let Self {
            storage,
            local,
            indexes,
            registry,
            #[cfg(not(target_arch = "wasm32"))]
            queue,
        } = self;
        let mut keys = Vec::new();
        #[cfg(not(target_arch = "wasm32"))]
        let mut pending = Vec::new();
        let mut final_writes = Vec::new();
        let mut slots = std::collections::HashMap::new();
        for write in &writes {
            let key = match write {
                WriteOp::Put {
                    ns: Namespace::Kv,
                    key,
                    ..
                }
                | WriteOp::Delete {
                    ns: Namespace::Kv,
                    key,
                } => key,
                _ => continue,
            };
            match slots.get(key).copied() {
                Some(slot) => final_writes[slot] = write,
                None => {
                    slots.insert(key, final_writes.len());
                    final_writes.push(write);
                }
            }
        }
        for write in final_writes {
            let (key, encoded) = match write {
                WriteOp::Put {
                    ns: Namespace::Kv,
                    key,
                    value,
                } => (key, Some(value)),
                WriteOp::Delete {
                    ns: Namespace::Kv,
                    key,
                } => (key, None),
                _ => continue,
            };
            keys.push(key.clone());
            #[cfg(not(target_arch = "wasm32"))]
            if queue.is_some() {
                let (collection, user_key) = split_kv_key(key).ok_or_else(|| LiteError::Storage {
                detail: format!("KV source key {key:?} lacks a collection separator: restore a valid key"),
            })?;
                let op = match encoded {
                    None => crate::sync::PendingKvOp::Delete,
                    Some(encoded) => {
                        let (deadline, body) = decode_value(encoded).ok_or_else(|| LiteError::Storage {
                        detail: format!("KV source value at {key:?} lacks its expiry prefix: restore a valid value"),
                    })?;
                        if !raw_puts && is_expired(deadline) {
                            crate::sync::PendingKvOp::Delete
                        } else if raw_puts {
                            crate::sync::PendingKvOp::put_raw(user_key, body, deadline)?
                        } else {
                            crate::sync::PendingKvOp::put_stored(user_key, body, deadline)?
                        }
                    }
                };
                pending.push(crate::sync::PendingKvWrite::new(collection, user_key, op));
            }
            #[cfg(target_arch = "wasm32")]
            let _ = encoded;
        }
        let images = super::indexes::kv_images(&writes, &indexes)?;
        let mut rows = indexes
            .prepare_durable_rows(IndexEngine::KeyValue, writes, images, |collection, id| {
                let storage = Arc::clone(&storage);
                async move { super::indexes::kv_row_by_doc_id(&*storage, &collection, &id).await }
            })
            .await?;
        let mut writes = rows.take_writes();
        let sorted_names = match truncate {
            Some(collection) => {
                let removal = indexes
                    .sorted_removal(&*storage, indexes.sorted_on(collection))
                    .await?;
                writes.extend(removal.ops);
                removal.names
            }
            None => {
                writes.extend(
                    super::sorted::plan_sorted_ops(
                        &*storage,
                        &indexes.sorted_by_collection(),
                        &writes,
                    )
                    .await?,
                );
                Vec::new()
            }
        };
        let publication = KvPublication {
            local,
            indexes,
            rows,
            keys,
            sorted_names,
            buffered,
        };
        #[cfg(not(target_arch = "wasm32"))]
        let queues = {
            let mut queues = Vec::new();
            if let Some(queue) = queue {
                queues.push(queue.prepare_writes(pending).await?);
            }
            queues
        };
        #[cfg(target_arch = "wasm32")]
        let _ = raw_puts;
        Ok(PreparedKv {
            storage,
            registry,
            writes,
            publication,
            #[cfg(not(target_arch = "wasm32"))]
            queues,
        })
    }
}

#[cfg(feature = "sql")]
pub(crate) fn engine_source<S: StorageEngine>(
    engine: &crate::query::engine::LiteQueryEngine<S>,
) -> KvSource<S> {
    KvSource {
        storage: Arc::clone(&engine.storage),
        local: Arc::clone(&engine.kv_local),
        indexes: Arc::clone(&engine.indexes),
        registry: Arc::clone(&engine.fts_state.commits),
        #[cfg(not(target_arch = "wasm32"))]
        queue: engine.kv_outbound.clone(),
    }
}

#[cfg(feature = "sql")]
pub(crate) async fn commit_engine<S: StorageEngine>(
    engine: &crate::query::engine::LiteQueryEngine<S>,
    writes: Vec<WriteOp>,
    truncate: Option<KvTruncate<'_>>,
) -> Result<(), LiteError> {
    crate::query::txn::kv::refuse_unstaged("that writes storage directly")?;
    let lease = WRITE_ORDER
        .try_with(Arc::clone)
        .map_err(|_| LiteError::Storage {
            detail: "KV source preparation lacks ordered admission: call the ordered source helper"
                .into(),
        })?;
    engine_source(engine)
        .commit(writes, lease, truncate, false, 0)
        .await
}

#[cfg(feature = "sql")]
pub(crate) async fn flush_engine<S: StorageEngine>(
    engine: &crate::query::engine::LiteQueryEngine<S>,
    lease: WriteOrderLease,
) -> Result<usize, LiteError> {
    let writes = engine.kv_local.write_buf.lock_or_recover().ops.clone();
    let count = writes.len();
    if count == 0 {
        return Ok(0);
    }
    let source = engine_source(engine);
    #[cfg(not(target_arch = "wasm32"))]
    let source = {
        let mut source = source;
        source.queue = None;
        source
    };
    source.commit(writes, lease, None, false, count).await?;
    Ok(count)
}

#[cfg(all(test, feature = "sql", not(target_arch = "wasm32")))]
#[path = "source_tests.rs"]
mod tests;

#[cfg(feature = "sql")]
pub(crate) async fn flush<S: StorageEngine>(
    engine: &crate::query::engine::LiteQueryEngine<S>,
) -> Result<usize, LiteError> {
    if let Some(pin) = crate::storage::snapshot_scope::scoped_pin() {
        pin.check_active()?;
        engine.fts_state.commits.check_readable()?;
        return Ok(0);
    }
    // An empty buffer holds nothing to commit. A reader then does not wait
    // for the write-order lock, which an open transaction block can hold.
    if engine.kv_local.write_buf.lock_or_recover().ops.is_empty() {
        engine.fts_state.commits.check_available()?;
        return Ok(0);
    }
    let lease = order(&engine.kv_local, &engine.fts_state.commits).await?;
    flush_engine(engine, lease).await
}

#[cfg(feature = "sql")]
pub(crate) async fn read<S: StorageEngine>(
    engine: &crate::query::engine::LiteQueryEngine<S>,
) -> Result<tokio::sync::OwnedRwLockReadGuard<()>, LiteError> {
    crate::storage::snapshot_scope::check_scoped_active()?;
    engine.fts_state.commits.check_readable()?;
    let guard = tokio::select! {
        error = engine.fts_state.commits.fenced() => return Err(error),
        guard = Arc::clone(&engine.kv_local.source_gate).read_owned() => guard,
    };
    engine.fts_state.commits.check_readable()?;
    Ok(guard)
}
