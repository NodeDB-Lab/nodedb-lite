// SPDX-License-Identifier: Apache-2.0

//! `NodeDbLite::flush` — persist all in-memory state to storage.

use crate::storage::engine::{StorageEngine, WriteOp};
use nodedb_types::Namespace;
use nodedb_types::error::NodeDbResult;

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
    ///
    /// Uses a 3-phase epoch-fenced protocol:
    /// 1. Brief `admit_exclusive`: drain KV, purge expired index versions, maintain
    ///    columnar, and capture snapshots + epochs for dirty artifacts only.
    /// 2. No `admit_exclusive`: serialize dirty CSRs and execute heavy segment/storage I/O.
    /// 3. Non-blocking `try_admit_exclusive`: verify per-subsystem epochs and commit
    ///    metadata, completeness markers, and clean flags only for unchanged subsystems;
    ///    skip commit cleanly if a writer or queued DDL holds admission so dirty flags
    ///    remain intact for the next flush.
    pub async fn flush(&self) -> NodeDbResult<()> {
        let _flush_guard = self.flush_lock.lock().await;
        let mut plan = {
            let permit = self.fts_state.admit_exclusive().await?;
            match self.capture_flush_plan(&permit).await? {
                Some(plan) => plan,
                None => return Ok(()),
            }
        };
        self.execute_flush_io(&mut plan).await?;
        let Some(permit) = self.fts_state.try_admit_exclusive()? else {
            return Ok(());
        };
        self.commit_flush_plan(plan, &permit).await
    }

    /// Flush while the caller already holds both `flush_lock` and `permit`.
    pub(crate) async fn flush_admitted(&self, permit: &TextMutationPermit) -> NodeDbResult<()> {
        let Some(mut plan) = self.capture_flush_plan(permit).await? else {
            return Ok(());
        };
        self.execute_flush_io(&mut plan).await?;
        self.commit_flush_plan(plan, permit).await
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

#[cfg(all(test, feature = "fts"))]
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

#[cfg(all(
    test,
    not(target_arch = "wasm32"),
    feature = "graph",
    feature = "vector",
    feature = "spatial"
))]
#[path = "flush_dirty_tests.rs"]
mod flush_dirty_tests;
