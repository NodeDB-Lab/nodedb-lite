// SPDX-License-Identifier: Apache-2.0

//! Phase 3 of `NodeDbLite::flush`: epoch-fenced metadata commit and clean-mark updates
//! under brief exclusive admission.

use std::sync::atomic::Ordering;

#[cfg(feature = "graph")]
use nodedb_types::Namespace;
#[cfg(any(feature = "graph", feature = "fts", feature = "spatial"))]
use nodedb_types::error::NodeDbError;
use nodedb_types::error::NodeDbResult;

use crate::engine::fts::coordinator::TextMutationPermit;
use crate::nodedb::lock_ext::LockExt;
use crate::storage::engine::StorageEngine;
#[cfg(feature = "graph")]
use crate::storage::engine::WriteOp;

#[cfg(feature = "graph")]
use super::super::types::META_CSR_COLLECTIONS;
use super::super::types::NodeDbLite;
#[cfg(feature = "vector")]
use super::indexes::VectorFlushKind;
use super::phase1::FlushPlan;

impl<S: StorageEngine> NodeDbLite<S> {
    /// Epoch-fenced commit of metadata, completeness markers, and dirty flags under `permit`.
    pub(super) async fn commit_flush_plan(
        &self,
        mut plan: FlushPlan,
        _permit: &TextMutationPermit,
    ) -> NodeDbResult<()> {
        #[cfg(feature = "vector")]
        if let Some(vector_cap) = plan.vector.take() {
            let mut commit_ops = Vec::new();
            let mut committed_stamps = Vec::new();
            let mut drain_keys = Vec::new();
            for item in vector_cap.items {
                let unchanged =
                    !item.invalidated && self.vector_state.key_epoch(&item.key) == item.epoch;
                match item.kind {
                    VectorFlushKind::Checkpoint {
                        mut prepared,
                        sidecar_op,
                    } => {
                        drain_keys.push(item.key.clone());
                        if unchanged {
                            let stamp = prepared.stamp.clone();
                            commit_ops.append(&mut prepared.ops);
                            if let Some(op) = sidecar_op {
                                commit_ops.push(op);
                            }
                            committed_stamps.push((item.key, stamp, item.epoch));
                        }
                    }
                    VectorFlushKind::ConfigOnly(op) => {
                        if unchanged {
                            commit_ops.push(op);
                        }
                    }
                }
            }

            let mut committed_removed = Vec::new();
            for (key, ep) in vector_cap.removed {
                if self.vector_state.key_epoch(&key) == ep {
                    committed_removed.push((key, ep));
                }
            }

            let meta_needed = vector_cap.meta_dirty
                || !committed_stamps.is_empty()
                || !committed_removed.is_empty();
            let meta_committed =
                if meta_needed && self.vector_state.metadata_epoch() == vector_cap.meta_epoch {
                    commit_ops.extend(self.vector_catalog_and_metadata_ops()?);
                    true
                } else {
                    false
                };

            if !commit_ops.is_empty() {
                self.storage.batch_write(&commit_ops).await?;
            }
            for (key, stamp, ep) in &committed_stamps {
                self.vector_state
                    .record_flushed_if_epoch(key, stamp.clone(), *ep);
            }
            for (key, ep) in &committed_removed {
                self.vector_state.clear_removed_if_epoch(key, *ep);
            }
            if meta_committed {
                self.vector_state
                    .clear_metadata_dirty_if_epoch(vector_cap.meta_epoch);
            }

            #[cfg(not(target_arch = "wasm32"))]
            super::segments::retire_vector_backings(
                self.storage.as_ref(),
                &drain_keys,
                !committed_removed.is_empty(),
            )
            .await?;
            #[cfg(target_arch = "wasm32")]
            let _ = drain_keys;
        }

        #[cfg(feature = "graph")]
        if let Some(csr_cap) = plan.csr.take() {
            let available = self.fts_state.commits.check_available().is_ok();
            let flushed_dirty: Vec<(String, u64)> = plan
                .csr_serialized
                .iter()
                .map(|(name, _, ep)| (name.clone(), *ep))
                .collect();
            let (cat_write, cat_ep_opt) = match csr_cap.catalog {
                Some((names, cat_ep)) => {
                    let unchanged = self.csr_state.lock_or_recover().catalog_epoch() == cat_ep;
                    if unchanged {
                        (Some(names), Some(cat_ep))
                    } else {
                        (None, None)
                    }
                }
                None => (None, None),
            };
            if let Some(names) = cat_write {
                let names_bytes = zerompk::to_msgpack_vec(&names)
                    .map_err(|e| NodeDbError::serialization("msgpack", e))?;
                self.storage
                    .batch_write(&[WriteOp::Put {
                        ns: Namespace::Meta,
                        key: META_CSR_COLLECTIONS.to_vec(),
                        value: names_bytes,
                    }])
                    .await?;
            }
            let all_clean = self.csr_state.lock_or_recover().commit_flush(
                &flushed_dirty,
                &csr_cap.removed,
                cat_ep_opt,
                false,
            );
            if all_clean && csr_cap.needs_complete && available {
                #[cfg(feature = "graph")]
                crate::engine::graph::checkpoint::persist_complete(self.storage.as_ref())
                    .await
                    .map_err(NodeDbError::from)?;
                self.csr_state
                    .lock_or_recover()
                    .clear_needs_complete_if_clean();
            }
        }

        #[cfg(feature = "spatial")]
        if let Some(spatial_cap) = plan.spatial.take() {
            let available = self.fts_state.commits.check_available().is_ok();
            let committed = self
                .spatial
                .lock_or_recover()
                .commit_selective_flush(spatial_cap.epoch, false);
            if committed && available && spatial_cap.needs_complete {
                crate::engine::spatial::trust::persist_complete(self.storage.as_ref())
                    .await
                    .map_err(NodeDbError::from)?;
                self.spatial
                    .lock_or_recover()
                    .clear_needs_complete_if_epoch(spatial_cap.epoch);
            }
        }

        #[cfg(feature = "fts")]
        if let Some((fts_epoch, fts_needs_complete)) = plan.fts_meta.take() {
            let revisions = {
                let mut manager = self.fts_state.manager.lock_or_recover();
                let can_complete =
                    self.fts_state.checkpoint_trusted() && !manager.has_degraded_collections();
                let committed = manager.commit_selective_flush(fts_epoch, false);
                (committed && can_complete && fts_needs_complete)
                    .then(|| manager.declaration_revisions())
            };
            if let Some(revisions) = revisions {
                crate::engine::fts::checkpoint::persist_checkpoint_complete(
                    self.storage.as_ref(),
                    &revisions,
                )
                .await
                .map_err(NodeDbError::from)?;
                self.fts_state
                    .manager
                    .lock_or_recover()
                    .clear_needs_complete_if_epoch(fts_epoch);
            }
        }

        if let Some(sparse_cap) = plan.sparse.take() {
            let available = self.fts_state.commits.check_available().is_ok();
            let committed = self
                .sparse_state
                .manager
                .lock_or_recover()
                .commit_selective_flush(sparse_cap.epoch, false);
            if committed
                && available
                && (sparse_cap.has_public_sources || sparse_cap.needs_complete)
            {
                let mut ops = if sparse_cap.has_public_sources {
                    crate::engine::sparse_vector::source::all_deletes(self.storage.as_ref()).await?
                } else {
                    Vec::new()
                };
                if sparse_cap.needs_complete {
                    ops.push(crate::engine::sparse_vector::trust::complete_op()?);
                }
                if !ops.is_empty() {
                    self.storage.batch_write(&ops).await?;
                }
                self.sparse_state
                    .manager
                    .lock_or_recover()
                    .clear_complete_if_epoch(sparse_cap.epoch);
            }
        }

        #[cfg(feature = "graph")]
        let csr_clean = !self.csr_state.lock_or_recover().is_dirty();
        #[cfg(not(feature = "graph"))]
        let csr_clean = true;
        #[cfg(feature = "vector")]
        let vector_clean = !self.vector_state.has_dirty();
        #[cfg(not(feature = "vector"))]
        let vector_clean = true;
        #[cfg(feature = "spatial")]
        let spatial_clean = !self.spatial.lock_or_recover().is_dirty();
        #[cfg(not(feature = "spatial"))]
        let spatial_clean = true;
        #[cfg(feature = "fts")]
        let fts_clean = !self.fts_state.manager.lock_or_recover().is_dirty();
        #[cfg(not(feature = "fts"))]
        let fts_clean = true;
        #[cfg(feature = "sql")]
        let indexes_clean = !self.query_engine.indexes.has_dirty();
        #[cfg(not(feature = "sql"))]
        let indexes_clean = true;
        let all_subsystems_clean = csr_clean
            && vector_clean
            && spatial_clean
            && fts_clean
            && !self.sparse_state.manager.lock_or_recover().is_dirty()
            && !self.crdt.lock_or_recover().has_dirty_state()
            && indexes_clean;
        if all_subsystems_clean {
            self.last_flushed_source_seq
                .store(plan.source_seq, Ordering::Release);
        }
        Ok(())
    }
}
