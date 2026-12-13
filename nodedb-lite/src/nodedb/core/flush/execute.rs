// SPDX-License-Identifier: Apache-2.0

//! `NodeDbLite::flush` — persist all in-memory state to storage.

use crate::storage::engine::{StorageEngine, WriteOp};
use nodedb_types::Namespace;
use nodedb_types::error::{NodeDbError, NodeDbResult};

use crate::engine::crdt::engine::local_rows::local_collection_key;
use crate::engine::crdt::{CrdtEngine, CrdtWriteKind, SyncWriteKind};
use crate::engine::fts::coordinator::TextMutationPermit;
use crate::nodedb::lock_ext::LockExt;

use super::super::types::{META_CRDT_DELTAS, META_LAST_FLUSHED_MID, NodeDbLite};

impl<S: StorageEngine> NodeDbLite<S> {
    /// Number of full CRDT snapshot exports performed since this handle was
    /// opened.
    ///
    /// A snapshot export costs O(document), so this is the term that decides
    /// both flush latency and how much the file grows per tick. It is a
    /// counter, not a timing, so a caller can assert on it directly: an idle
    /// store must not advance it.
    pub fn crdt_snapshot_export_count(&self) -> u64 {
        self.crdt.lock_or_recover().snapshot_export_count()
    }

    /// Number of unsent-delta queue entries written since this handle was
    /// opened.
    ///
    /// The queue is append-only, so this advances by what was added, not by
    /// the queue's length. An idle store must not advance it at all.
    pub fn crdt_delta_write_count(&self) -> u64 {
        self.crdt.lock_or_recover().pending_delta_write_count()
    }

    /// Persist all in-memory state to storage (call before shutdown).
    pub async fn flush(&self) -> NodeDbResult<()> {
        let permit = self.fts_state.admit_exclusive().await?;
        self.flush_admitted(&permit).await
    }

    pub(crate) async fn flush_admitted(&self, permit: &TextMutationPermit) -> NodeDbResult<()> {
        // One flush at a time: the CRDT update sequence is allocated under the
        // `crdt` guard but committed after it is released, so concurrent
        // flushes hand out the same numbers. See `flush_lock`.
        let _flush_guard = self.flush_lock.lock().await;
        if !self.is_dirty() {
            return Ok(());
        }

        // Drain the buffered KV writes first — they have their own batch-commit
        // path. Without it, `flush()` and the auto-flush timer leave KV `put`s
        // unpersisted, against "persist all in-memory state".
        self.kv_flush_inner().await?;
        // Capture `source_seq` after `kv_flush_inner()` because its
        // `SourceHook::at_publish` bumps `source_seq`; capturing before would
        // leave `last_flushed_source_seq` behind and `is_dirty()` true.
        let source_seq = self.fts_state.commits.snapshots.source_seq();

        let vector_keys: Vec<_> = self
            .vector_state
            .index_configs
            .lock_or_recover()
            .keys()
            .cloned()
            .collect();
        for key in vector_keys {
            crate::engine::vector::durable::check_source_authority(&self.vector_state, &key)
                .await?;
        }

        // ── Vector and R-tree version purge ──────────────────────────────────
        // Runs before the index checkpoints below, so they persist the purged
        // history. Enforce retained-byte bounds first so expired oldest pins
        // are flagged before maintenance proceeds.
        let garbage = self.storage.garbage_estimate().await?;
        self.fts_state
            .commits
            .snapshots
            .enforce_retained_bytes(garbage.retained_bytes);
        self.purge_index_versions().await?;

        let mut ops = Vec::new();

        // Delta entries already on disk. Restore prefers these over the bulk
        // blob. An entry that is not pending (acknowledged by Origin, or
        // replaced by a peer-id rotation that re-authored the row) comes back
        // on the next open and is pushed again unless removed. They are deleted in
        // the same batch that writes the current set.
        let persisted_delta_keys: Vec<Vec<u8>> = self
            .storage
            .scan_prefix(Namespace::Crdt, b"delta:")
            .await?
            .into_iter()
            .map(|(key, _)| key)
            .collect();

        // ── Persist one CRDT snapshot per collection (CRC32C wrapped) ──
        // Each collection owns its own Loro document, so each gets its own
        // storage entry under `loro_snapshot:<collection>`.
        //
        // A collection whose frontier has not moved is not written at all; one
        // that has moved is written as an update since its last persisted
        // frontier, and only periodically as a fresh snapshot. Exporting a full
        // snapshot per collection per tick cost O(document) regardless of the
        // write rate — unbounded file growth on an otherwise idle store, and an
        // export duty cycle that starved readers once the document outgrew the
        // flush interval.
        let (persisted, written_deltas, retired_deltas, index_flush) = {
            let crdt = self.crdt.lock_or_recover();
            let plan = crdt.plan_persistence()?;
            let mut persisted = Vec::with_capacity(plan.len());
            for write in plan {
                persisted.push(write.persisted());
                append_crdt_state_write(&mut ops, &write);
            }

            // Write pending deltas individually (append-only persistence).
            // Each delta is stored under `crdt:delta:{mutation_id:016x}`.
            //
            // Only the entries added or edited since the last flush are
            // written. The queue is append-only and each entry owns its key,
            // so rewriting an unchanged one stores bytes identical to the ones
            // already there — and a replica with no Origin to acknowledge its
            // deltas accumulates them without bound, which made that rewrite
            // the whole outbox, once per `auto_flush_ms`.
            let pending = crdt.pending_deltas();
            let max_mid = crdt.pending_max_mutation_id();

            let live_keys: std::collections::HashSet<Vec<u8>> = pending
                .iter()
                .map(|d| CrdtEngine::delta_storage_key(d.mutation_id))
                .collect();
            let retired_deltas: Vec<_> = crdt.pending_retirements().collect();
            let mut retired_keys: std::collections::HashSet<Vec<u8>> = retired_deltas
                .iter()
                .map(|(id, _)| CrdtEngine::delta_storage_key(*id))
                .collect();
            for key in persisted_delta_keys {
                if !live_keys.contains(&key) {
                    retired_keys.insert(key);
                }
            }
            let retired_any = !retired_keys.is_empty();
            for key in retired_keys {
                ops.push(WriteOp::Delete {
                    ns: Namespace::Crdt,
                    key,
                });
            }

            // The revision each entry was written at travels with it: the
            // acknowledgement below happens after an await, and an entry queued
            // or re-sequenced in that window was never in this batch.
            let mut written_deltas: Vec<(u64, u64)> = Vec::new();
            for (delta, revision) in crdt.pending_deltas_needing_write() {
                let key = CrdtEngine::delta_storage_key(delta.mutation_id);
                let value = CrdtEngine::serialize_delta(delta)?;
                written_deltas.push((delta.mutation_id, revision));
                ops.push(WriteOp::Put {
                    ns: Namespace::Crdt,
                    key,
                    value,
                });
            }

            // Legacy bulk blob (for clients that haven't upgraded to incremental
            // restore). It duplicates every entry above, so it is rewritten only
            // when the queue actually changed rather than on every tick.
            let queue_changed = retired_any || crdt.has_unpersisted_deltas();
            let deltas_bulk = if queue_changed {
                Some(crdt.serialize_pending_deltas()?)
            } else {
                None
            };
            append_crdt_queue_metadata(&mut ops, deltas_bulk, max_mid);

            // Index entries in the same batch and lock hold as the rows.
            let index_flush = self.query_engine.indexes.stage_flush(&mut ops);

            (persisted, written_deltas, retired_deltas, index_flush)
        };

        let mut jobs = self.stage_indexes(&mut ops)?;
        let csr_present = jobs.csr_present;
        super::segments::write_vector_backings(self.storage.as_ref(), &mut jobs, &mut ops).await?;
        #[cfg(not(target_arch = "wasm32"))]
        let vector_heads: Vec<_> = jobs.vectors.iter().map(|(key, _)| key.clone()).collect();
        self.storage.batch_write(&ops).await?;

        // The CRDT writes are durable now, so advance the frontiers and the
        // checkpoint accounting. Doing this only after the write means a failed
        // batch leaves every collection outstanding and the next flush retries
        // it.
        {
            let mut crdt = self.crdt.lock_or_recover();
            crdt.mark_persisted(persisted);
            crdt.mark_pending_deltas_persisted(written_deltas);
            crdt.mark_pending_retirements_persisted(retired_deltas);
        }
        self.query_engine.indexes.mark_flushed(index_flush);
        super::segments::publish_vectors(&self.vector_state, &mut jobs);

        #[cfg(not(target_arch = "wasm32"))]
        super::segments::retire_vector_backings(self.storage.as_ref(), &vector_heads).await?;
        #[cfg(not(target_arch = "wasm32"))]
        super::segments::write_segments(self.storage.as_ref(), jobs).await?;
        #[cfg(target_arch = "wasm32")]
        let _ = jobs;
        // Every CSR checkpoint is stored. A fenced database keeps them untrusted.
        if csr_present && self.fts_state.commits.check_available().is_ok() {
            crate::engine::graph::checkpoint::persist_complete(self.storage.as_ref())
                .await
                .map_err(NodeDbError::from)?;
        }

        // ── Persist spatial indices (separate batch — includes docmap) ────────
        let (spatial_checkpoints, spatial_doc_to_entry, spatial_next_id) =
            self.spatial.lock_or_recover().checkpoint_data()?;
        crate::engine::spatial::checkpoint::flush_spatial(
            self.storage.as_ref(),
            &spatial_checkpoints,
            &spatial_doc_to_entry,
            spatial_next_id,
        )
        .await?;
        // The spatial checkpoint is stored. A fenced database keeps it untrusted.
        if self.fts_state.commits.check_available().is_ok() {
            crate::engine::spatial::trust::persist_complete(self.storage.as_ref())
                .await
                .map_err(NodeDbError::from)?;
        }

        // ── Persist FTS indices (separate batch — potentially large) ──
        // Serialize is synchronous (no I/O); do it inside the lock so we don't
        // need to clone FtsIndex.  The resulting ops + segment blobs are written
        // to storage after the lock is released.
        let (fts_ops, fts_segment_writes) = {
            let fts = self.fts_state.manager.lock_or_recover();
            let (indices, id_to_surrogate, next_surrogate) = fts.checkpoint_data();
            crate::engine::fts::checkpoint::serialize_fts(indices, id_to_surrogate, next_surrogate)?
        };
        crate::engine::fts::checkpoint::write_serialized_fts(
            self.storage.as_ref(),
            fts_ops,
            fts_segment_writes,
        )
        .await?;

        // ── Persist sparse-vector inverted indices ────────────────────────────
        // Capture under the manager lock, then replace the complete checkpoint
        // and retire the public source rows atomically.
        self.write_sparse_checkpoint().await?;

        // ── Columnar: flush due memtables, purge versions, persist state ─────
        // Every columnar write keeps the version it ends as history. This
        // pass purges history below each collection's horizon and compacts
        // the segments it thinned, so segments do not grow without bound.
        self.maintain_columnar(permit).await?;

        // ── Spill the FTS staging buffer to its durable queue ────────────────
        // Spilling here keeps the staging buffer bounded and makes its
        // entries durable before the next sync transport drain.
        #[cfg(not(target_arch = "wasm32"))]
        if let Some(q) = &self.fts_outbound {
            q.flush_staging().await.map_err(NodeDbError::from)?;
        }
        #[cfg(not(target_arch = "wasm32"))]
        if let Some(q) = &self.spatial_outbound {
            q.flush_staging().await.map_err(NodeDbError::from)?;
        }

        let trusted_revisions = self
            .fts_state
            .checkpoint_trusted()
            .then(|| {
                let manager = self.fts_state.manager.lock_or_recover();
                (!manager.has_degraded_collections()).then(|| manager.declaration_revisions())
            })
            .flatten();
        if let Some(revisions) = trusted_revisions {
            crate::engine::fts::checkpoint::persist_checkpoint_complete(
                self.storage.as_ref(),
                &revisions,
            )
            .await
            .map_err(NodeDbError::from)?;
        }
        self.last_flushed_source_seq
            .store(source_seq, std::sync::atomic::Ordering::Release);
        Ok(())
    }
}

/// Append a CRDT state write: a CRC-wrapped checkpoint or update, or the
/// CRC-wrapped rows of a local-only collection.
pub(crate) fn append_crdt_state_write(
    ops: &mut Vec<WriteOp>,
    write: &crate::engine::crdt::CrdtWrite,
) {
    match &write.kind {
        CrdtWriteKind::Checkpoint { superseded_deltas } => {
            for seq in 0..*superseded_deltas {
                ops.push(WriteOp::Delete {
                    ns: Namespace::LoroState,
                    key: CrdtEngine::state_delta_key_for(&write.collection, seq),
                });
            }
            ops.push(WriteOp::Put {
                ns: Namespace::LoroState,
                key: CrdtEngine::snapshot_key_for(&write.collection),
                value: crate::storage::checksum::wrap(&write.bytes),
            });
        }
        CrdtWriteKind::Delta { seq } => ops.push(WriteOp::Put {
            ns: Namespace::LoroState,
            key: CrdtEngine::state_delta_key_for(&write.collection, *seq),
            value: crate::storage::checksum::wrap(&write.bytes),
        }),
        CrdtWriteKind::Rows { marker } => {
            if *marker {
                ops.push(WriteOp::Put {
                    ns: Namespace::LoroState,
                    key: local_collection_key(&write.collection),
                    value: Vec::new(),
                });
            }
            for row in &write.rows {
                ops.push(match &row.body {
                    Some(body) => WriteOp::Put {
                        ns: Namespace::LoroState,
                        key: row.key.clone(),
                        value: crate::storage::checksum::wrap(body),
                    },
                    None => WriteOp::Delete {
                        ns: Namespace::LoroState,
                        key: row.key.clone(),
                    },
                });
            }
        }
        CrdtWriteKind::SyncOnly => {}
    }
    if let Some(sync) = &write.sync {
        match sync.kind {
            SyncWriteKind::Checkpoint { superseded_deltas } => {
                for seq in 0..superseded_deltas {
                    ops.push(WriteOp::Delete {
                        ns: Namespace::LoroState,
                        key: CrdtEngine::sync_state_delta_key_for(&write.collection, seq),
                    });
                }
                ops.push(WriteOp::Put {
                    ns: Namespace::LoroState,
                    key: CrdtEngine::sync_snapshot_key_for(&write.collection),
                    value: crate::storage::checksum::wrap(&sync.bytes),
                });
            }
            SyncWriteKind::Delta { seq } => ops.push(WriteOp::Put {
                ns: Namespace::LoroState,
                key: CrdtEngine::sync_state_delta_key_for(&write.collection, seq),
                value: crate::storage::checksum::wrap(&sync.bytes),
            }),
        }
    }
}

/// Append canonical queue metadata alongside its exact native state and outbox writes.
pub(crate) fn append_crdt_queue_metadata(
    ops: &mut Vec<WriteOp>,
    bulk: Option<Vec<u8>>,
    max_mutation_id: u64,
) {
    if let Some(value) = bulk {
        ops.push(WriteOp::Put {
            ns: Namespace::Crdt,
            key: META_CRDT_DELTAS.to_vec(),
            value,
        });
    }
    ops.push(WriteOp::Put {
        ns: Namespace::Meta,
        key: META_LAST_FLUSHED_MID.to_vec(),
        value: max_mutation_id.to_le_bytes().to_vec(),
    });
}

/// Incremental entries completely replace the legacy queue image in this atomic batch.
pub(crate) fn append_incremental_crdt_queue_metadata(ops: &mut Vec<WriteOp>, max_mutation_id: u64) {
    ops.push(WriteOp::Delete {
        ns: Namespace::Crdt,
        key: META_CRDT_DELTAS.to_vec(),
    });
    append_crdt_queue_metadata(ops, None, max_mutation_id);
}

#[cfg(test)]
mod tests {
    use crate::nodedb::LockExt;
    use crate::{LiteConfig, NodeDbLite, PagedbStorageMem};
    use nodedb_client::NodeDb;
    use nodedb_types::Value;
    use nodedb_types::document::Document;

    #[tokio::test]
    async fn successful_flush_preserves_interrupted_mutation_distrust() {
        let storage = PagedbStorageMem::open_in_memory().await.unwrap();
        let db = NodeDbLite::open_with_config(
            storage,
            LiteConfig {
                auto_flush_ms: 0,
                sync_enabled: false,
                ..LiteConfig::default()
            },
        )
        .await
        .unwrap();
        drop(db.fts_state.admit_mutation().await.unwrap());
        let mut document = Document::new("one");
        document.set("body", Value::String("laterwrite".into()));
        db.document_put("articles", document).await.unwrap();
        db.flush().await.unwrap();
        let revisions = db
            .fts_state
            .manager
            .lock_or_recover()
            .declaration_revisions();
        assert!(!crate::engine::fts::checkpoint::checkpoint_compatible(
            db.storage.as_ref(), &revisions,
        ).await.unwrap());
        assert!(!db.fts_state.checkpoint_trusted());
    }
}
