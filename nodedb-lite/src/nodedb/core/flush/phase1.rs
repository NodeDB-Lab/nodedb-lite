// SPDX-License-Identifier: Apache-2.0

//! Phase 1 of `NodeDbLite::flush`: brief exclusive capture of dirty state and epochs.

use std::sync::atomic::Ordering;

use nodedb_types::Namespace;
use nodedb_types::error::NodeDbResult;

use crate::engine::crdt::CrdtEngine;
#[cfg(feature = "fts")]
use crate::engine::fts::checkpoint::FtsFlushCapture;
use crate::engine::fts::coordinator::TextMutationPermit;
#[cfg(feature = "graph")]
use crate::engine::graph::tracker::CsrFlushCapture;
use crate::engine::sparse_vector::dirty::SparseFlushCapture;
#[cfg(feature = "spatial")]
use crate::engine::spatial::dirty::SpatialFlushCapture;
use crate::nodedb::lock_ext::LockExt;
use crate::storage::engine::{StorageEngine, WriteOp};

use super::super::types::NodeDbLite;
use super::execute::{append_crdt_queue_metadata, append_crdt_state_write};
#[cfg(feature = "vector")]
use super::indexes::VectorFlushCapture;

pub(super) struct FlushPlan {
    pub(super) source_seq: u64,
    #[cfg(feature = "graph")]
    pub(super) csr: Option<CsrFlushCapture>,
    #[cfg(feature = "graph")]
    pub(super) csr_serialized: Vec<(String, Vec<u8>, u64)>,
    #[cfg(feature = "vector")]
    pub(super) vector: Option<VectorFlushCapture>,
    #[cfg(feature = "spatial")]
    pub(super) spatial: Option<SpatialFlushCapture>,
    #[cfg(feature = "fts")]
    pub(super) fts: Option<FtsFlushCapture>,
    #[cfg(feature = "fts")]
    pub(super) fts_meta: Option<(u64, bool)>,
    pub(super) sparse: Option<SparseFlushCapture>,
    pub(super) flush_fts_outbound: bool,
    pub(super) flush_spatial_outbound: bool,
}

impl<S: StorageEngine> NodeDbLite<S> {
    /// Capture dirty state and epochs under `permit`, before dropping admission for Phase 2 I/O.
    pub(super) async fn capture_flush_plan(
        &self,
        permit: &TextMutationPermit,
    ) -> NodeDbResult<Option<FlushPlan>> {
        if !self.is_dirty() {
            return Ok(None);
        }

        self.kv_flush_inner().await?;
        let source_seq = self.fts_state.commits.snapshots.source_seq();

        let garbage = self.storage.garbage_estimate().await?;
        self.fts_state
            .commits
            .snapshots
            .enforce_retained_bytes(garbage.retained_bytes);
        self.purge_index_versions().await?;
        self.maintain_columnar(permit).await?;

        let need_delta_scan = {
            let crdt = self.crdt.lock_or_recover();
            !crdt.delta_storage_reconciled
                || crdt.has_pending_retirements()
                || crdt.has_unpersisted_deltas()
        };
        let persisted_delta_keys: Option<Vec<Vec<u8>>> = if need_delta_scan {
            Some(
                self.storage
                    .scan_prefix(Namespace::Crdt, b"delta:")
                    .await?
                    .into_iter()
                    .map(|(key, _)| key)
                    .collect(),
            )
        } else {
            None
        };
        let crdt_scanned_deltas = persisted_delta_keys.is_some();

        let mut crdt_ops = Vec::new();
        #[cfg_attr(not(feature = "sql"), allow(unused_variables))]
        let (crdt_persisted, crdt_written_deltas, crdt_retired_deltas, index_flush) = {
            let crdt = self.crdt.lock_or_recover();
            let plan = crdt.plan_persistence()?;
            let mut persisted = Vec::with_capacity(plan.len());
            for write in plan {
                persisted.push(write.persisted());
                append_crdt_state_write(&mut crdt_ops, &write);
            }

            let pending = crdt.pending_deltas();
            let max_mid = crdt.pending_max_mutation_id();
            let retired_deltas: Vec<_> = crdt.pending_retirements().collect();
            let mut retired_keys: std::collections::HashSet<Vec<u8>> = retired_deltas
                .iter()
                .map(|(id, _)| CrdtEngine::delta_storage_key(*id))
                .collect();
            if let Some(on_disk) = persisted_delta_keys {
                let live_keys: std::collections::HashSet<Vec<u8>> = pending
                    .iter()
                    .map(|d| CrdtEngine::delta_storage_key(d.mutation_id))
                    .collect();
                for key in on_disk {
                    if !live_keys.contains(&key) {
                        retired_keys.insert(key);
                    }
                }
            }
            let retired_any = !retired_keys.is_empty();
            for key in retired_keys {
                crdt_ops.push(WriteOp::Delete {
                    ns: Namespace::Crdt,
                    key,
                });
            }

            let mut written_deltas: Vec<(u64, u64)> = Vec::new();
            for (delta, revision) in crdt.pending_deltas_needing_write() {
                let key = CrdtEngine::delta_storage_key(delta.mutation_id);
                let value = CrdtEngine::serialize_delta(delta)?;
                written_deltas.push((delta.mutation_id, revision));
                crdt_ops.push(WriteOp::Put {
                    ns: Namespace::Crdt,
                    key,
                    value,
                });
            }

            let queue_changed = retired_any || crdt.has_unpersisted_deltas();
            if queue_changed || !persisted.is_empty() {
                let deltas_bulk = if queue_changed {
                    Some(crdt.serialize_pending_deltas()?)
                } else {
                    None
                };
                append_crdt_queue_metadata(&mut crdt_ops, deltas_bulk, max_mid);
            }

            #[cfg(feature = "sql")]
            let index_flush = self.query_engine.indexes.stage_flush(&mut crdt_ops);
            #[cfg(not(feature = "sql"))]
            let index_flush = ();
            (persisted, written_deltas, retired_deltas, index_flush)
        };

        if !crdt_ops.is_empty() {
            self.storage.batch_write(&crdt_ops).await?;
        }
        if !crdt_ops.is_empty() || crdt_scanned_deltas {
            let mut crdt = self.crdt.lock_or_recover();
            crdt.mark_persisted(crdt_persisted);
            crdt.mark_pending_deltas_persisted(crdt_written_deltas);
            crdt.mark_pending_retirements_persisted(crdt_retired_deltas);
            if crdt_scanned_deltas {
                crdt.delta_storage_reconciled = true;
            }
        }
        #[cfg(feature = "sql")]
        self.query_engine.indexes.mark_flushed(index_flush);

        #[cfg(feature = "vector")]
        let vector = self.capture_vector_flush().await?;
        #[cfg(feature = "graph")]
        let csr = {
            let csr_map = self.csr.lock_or_recover();
            self.csr_state.lock_or_recover().capture_flush(&csr_map)
        };
        #[cfg(feature = "spatial")]
        let spatial = self.spatial.lock_or_recover().capture_selective_flush()?;
        #[cfg(feature = "fts")]
        let fts = self
            .fts_state
            .manager
            .lock_or_recover()
            .capture_selective_flush()?;
        let sparse = self
            .sparse_state
            .manager
            .lock_or_recover()
            .capture_selective_flush()?;

        #[cfg(not(target_arch = "wasm32"))]
        let flush_fts_outbound = self.fts_outbound.as_ref().is_some_and(|q| q.has_staged());
        #[cfg(target_arch = "wasm32")]
        let flush_fts_outbound = false;

        #[cfg(not(target_arch = "wasm32"))]
        let flush_spatial_outbound = self
            .spatial_outbound
            .as_ref()
            .is_some_and(|q| q.has_staged());
        #[cfg(target_arch = "wasm32")]
        let flush_spatial_outbound = false;

        #[cfg(feature = "graph")]
        let csr_none = csr.is_none();
        #[cfg(not(feature = "graph"))]
        let csr_none = true;
        #[cfg(feature = "vector")]
        let vector_none = vector.is_none();
        #[cfg(not(feature = "vector"))]
        let vector_none = true;
        #[cfg(feature = "spatial")]
        let spatial_none = spatial.is_none();
        #[cfg(not(feature = "spatial"))]
        let spatial_none = true;
        #[cfg(feature = "fts")]
        let fts_none = fts.is_none();
        #[cfg(not(feature = "fts"))]
        let fts_none = true;

        if csr_none
            && vector_none
            && spatial_none
            && fts_none
            && sparse.is_none()
            && !flush_fts_outbound
            && !flush_spatial_outbound
        {
            #[cfg(feature = "sql")]
            let indexes_clean = !self.query_engine.indexes.has_dirty();
            #[cfg(not(feature = "sql"))]
            let indexes_clean = true;
            if !self.crdt.lock_or_recover().has_dirty_state() && indexes_clean {
                self.last_flushed_source_seq
                    .store(source_seq, Ordering::Release);
            }
            return Ok(None);
        }

        Ok(Some(FlushPlan {
            source_seq,
            #[cfg(feature = "graph")]
            csr,
            #[cfg(feature = "graph")]
            csr_serialized: Vec::new(),
            #[cfg(feature = "vector")]
            vector,
            #[cfg(feature = "spatial")]
            spatial,
            #[cfg(feature = "fts")]
            fts,
            #[cfg(feature = "fts")]
            fts_meta: None,
            sparse,
            flush_fts_outbound,
            flush_spatial_outbound,
        }))
    }
}
