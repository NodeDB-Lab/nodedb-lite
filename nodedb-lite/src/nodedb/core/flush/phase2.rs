// SPDX-License-Identifier: Apache-2.0

//! Phase 2 of `NodeDbLite::flush`: heavy serialization and segment/storage I/O
//! executed with `admit_exclusive` released.

#[cfg(any(not(target_arch = "wasm32"), feature = "graph"))]
use nodedb_types::error::NodeDbError;
use nodedb_types::error::NodeDbResult;

use crate::storage::engine::StorageEngine;
#[cfg(feature = "graph")]
use crate::storage::engine::WriteOp;
#[cfg(feature = "graph")]
use nodedb_types::Namespace;

use super::super::types::NodeDbLite;
use super::phase1::FlushPlan;

impl<S: StorageEngine> NodeDbLite<S> {
    /// Run heavy serialization and durable segment/payload writes outside `admit_exclusive`.
    pub(super) async fn execute_flush_io(&self, plan: &mut FlushPlan) -> NodeDbResult<()> {
        #[cfg(feature = "graph")]
        if let Some(csr_cap) = &plan.csr {
            let mut serialized = Vec::with_capacity(csr_cap.dirty.len());
            for (name, index, epoch) in &csr_cap.dirty {
                let bytes = index
                    .checkpoint_to_bytes()
                    .map_err(|e| NodeDbError::serialization("csr-checkpoint", e))?;
                serialized.push((name.clone(), bytes, *epoch));
            }
            plan.csr_serialized = serialized;
        }

        #[cfg(feature = "graph")]
        if let Some(csr_cap) = &plan.csr {
            let mut batch_ops = Vec::new();
            let mutating_csr = !plan.csr_serialized.is_empty() || !csr_cap.removed.is_empty();
            if mutating_csr || csr_cap.needs_complete {
                batch_ops.push(crate::engine::graph::checkpoint::incomplete_op()?);
            }
            #[cfg(not(target_arch = "wasm32"))]
            let use_kv_csr = self.storage.as_graph_segment_ext().is_none();
            #[cfg(target_arch = "wasm32")]
            let use_kv_csr = true;
            if use_kv_csr {
                for (name, bytes, _) in &plan.csr_serialized {
                    batch_ops.push(WriteOp::Put {
                        ns: Namespace::Graph,
                        key: format!("csr:{name}").into_bytes(),
                        value: crate::storage::checksum::wrap(bytes),
                    });
                }
                for (name, _) in &csr_cap.removed {
                    batch_ops.push(WriteOp::Delete {
                        ns: Namespace::Graph,
                        key: format!("csr:{name}").into_bytes(),
                    });
                }
            }
            if !batch_ops.is_empty() {
                self.storage.batch_write(&batch_ops).await?;
            }
        }

        #[cfg(all(not(target_arch = "wasm32"), feature = "graph"))]
        if let Some(csr_cap) = &plan.csr {
            super::segments::write_csr_segments(
                self.storage.as_ref(),
                &plan.csr_serialized,
                &csr_cap.removed,
            )
            .await?;
        }

        #[cfg(feature = "vector")]
        if let Some(vector_cap) = &mut plan.vector {
            super::segments::write_vector_backings(
                self.storage.as_ref(),
                &self.vector_state,
                vector_cap,
            )
            .await?;
        }

        #[cfg(feature = "spatial")]
        if let Some(spatial_cap) = &plan.spatial {
            crate::engine::spatial::checkpoint::flush_spatial_selective(
                self.storage.as_ref(),
                spatial_cap,
            )
            .await?;
        }

        #[cfg(feature = "fts")]
        if let Some(fts_cap) = plan.fts.take() {
            plan.fts_meta = Some((fts_cap.epoch, fts_cap.needs_complete));
            crate::engine::fts::checkpoint::write_serialized_fts_selective(
                self.storage.as_ref(),
                fts_cap,
            )
            .await?;
        }

        if let Some(sparse_cap) = &plan.sparse
            && !sparse_cap.ops.is_empty()
        {
            self.storage.batch_write(&sparse_cap.ops).await?;
        }

        #[cfg(not(target_arch = "wasm32"))]
        if plan.flush_fts_outbound
            && let Some(q) = &self.fts_outbound
        {
            q.flush_staging().await.map_err(NodeDbError::from)?;
        }
        #[cfg(not(target_arch = "wasm32"))]
        if plan.flush_spatial_outbound
            && let Some(q) = &self.spatial_outbound
        {
            q.flush_staging().await.map_err(NodeDbError::from)?;
        }

        Ok(())
    }
}
