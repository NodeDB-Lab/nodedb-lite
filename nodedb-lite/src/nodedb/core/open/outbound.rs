// SPDX-License-Identifier: Apache-2.0

//! Sync outbound queue wiring: per-engine durable queues and array CRDT sync state.
//!
//! Compiled out on wasm32 — Lite's sync path (and therefore these outbound
//! queues) is native-only.

use std::sync::Arc;

use nodedb_types::error::{NodeDbError, NodeDbResult};

use crate::nodedb::core::types::NodeDbLite;
use crate::storage::engine::StorageEngine;

/// Per-engine sync outbound queues wired up when sync is enabled.
///
/// Grouped into a struct (rather than a tuple) so [`NodeDbLite::build_outbound_queues`]
/// avoids an unwieldy multi-`Option<Arc<..>>` return signature.
#[cfg(not(target_arch = "wasm32"))]
pub(super) struct OutboundQueues<S: StorageEngine> {
    pub(super) columnar_outbound: Option<Arc<crate::sync::ColumnarOutbound<S>>>,
    pub(super) vector_outbound: Option<Arc<crate::sync::VectorOutbound<S>>>,
    pub(super) fts_outbound: Option<Arc<crate::sync::FtsOutbound<S>>>,
    pub(super) spatial_outbound: Option<Arc<crate::sync::SpatialOutbound<S>>>,
    pub(super) timeseries_outbound: Option<Arc<crate::sync::TimeseriesOutbound<S>>>,
    pub(super) kv_outbound: Option<Arc<crate::sync::KvOutbound<S>>>,
}

/// Array CRDT sync state: send path and receive path.
#[cfg(all(not(target_arch = "wasm32"), feature = "array"))]
pub(super) struct ArraySyncState<S: StorageEngine> {
    pub(super) array_schemas: Arc<crate::sync::array::SchemaRegistry<S>>,
    pub(super) array_outbound: Arc<crate::sync::array::ArrayOutbound<S>>,
    pub(super) array_outbound_writer: Option<Arc<crate::sync::array::ArrayOutbound<S>>>,
    pub(super) array_inbound: Arc<crate::sync::array::ArrayInbound<S>>,
}

impl<S: StorageEngine> NodeDbLite<S> {
    /// Wire per-engine sync outbound queues when sync is enabled (native only).
    #[cfg(not(target_arch = "wasm32"))]
    pub(super) async fn build_outbound_queues(
        storage: &Arc<S>,
        sync_enabled: bool,
        outbound_queue_cap: usize,
        vector_outbound: Option<Arc<crate::sync::VectorOutbound<S>>>,
        fts_outbound: Option<Arc<crate::sync::FtsOutbound<S>>>,
    ) -> NodeDbResult<OutboundQueues<S>> {
        #[cfg(feature = "columnar")]
        let columnar_outbound = {
            let columnar_queue = Arc::new(
                crate::sync::ColumnarOutbound::open_with_cap(
                    Arc::clone(storage),
                    outbound_queue_cap,
                )
                .await?,
            );
            sync_enabled.then_some(columnar_queue)
        };
        #[cfg(not(feature = "columnar"))]
        let columnar_outbound = None;

        #[cfg(feature = "spatial")]
        let spatial_outbound_init: Option<Arc<crate::sync::SpatialOutbound<S>>> = if sync_enabled {
            let q = Arc::new(
                crate::sync::SpatialOutbound::open_with_cap(
                    Arc::clone(storage),
                    outbound_queue_cap,
                )
                .await?,
            );
            Some(q)
        } else {
            None
        };
        #[cfg(not(feature = "spatial"))]
        let spatial_outbound_init = None;

        let timeseries_queue = Arc::new(
            crate::sync::TimeseriesOutbound::open_with_cap(Arc::clone(storage), outbound_queue_cap)
                .await?,
        );
        let timeseries_outbound_init = sync_enabled.then_some(timeseries_queue);
        let kv_queue = Arc::new(
            crate::sync::KvOutbound::open_with_cap(Arc::clone(storage), outbound_queue_cap).await?,
        );
        let kv_outbound = sync_enabled.then_some(kv_queue);

        Ok(OutboundQueues {
            columnar_outbound,
            vector_outbound,
            fts_outbound,
            spatial_outbound: spatial_outbound_init,
            timeseries_outbound: timeseries_outbound_init,
            kv_outbound,
        })
    }

    /// Build array CRDT sync send and receive state on native targets.
    #[cfg(all(not(target_arch = "wasm32"), feature = "array"))]
    pub(super) async fn build_array_sync_state(
        storage: &Arc<S>,
        array_state: &Arc<tokio::sync::Mutex<crate::engine::array::engine::ArrayEngineState>>,
        access: crate::storage::access::StoreAccess,
        sync_enabled: bool,
    ) -> NodeDbResult<ArraySyncState<S>> {
        // ── Array CRDT sync state (non-wasm only) ─────────────────────────────
        let array_replica = Arc::new(
            crate::sync::array::ReplicaState::load_with(&**storage, access)
                .await
                .map_err(NodeDbError::from)?,
        );
        let array_schemas = Arc::new(
            crate::sync::array::SchemaRegistry::load(
                Arc::clone(storage),
                Arc::clone(&array_replica),
            )
            .await?,
        );
        let array_op_log = Arc::new(crate::sync::array::KvOpLogStore::new(Arc::clone(storage)));
        let array_pending = Arc::new(crate::sync::array::PendingQueue::new(Arc::clone(storage)));
        let array_outbound = Arc::new(crate::sync::array::ArrayOutbound::new(
            Arc::clone(&array_op_log),
            Arc::clone(&array_pending),
            Arc::clone(&array_schemas),
            Arc::clone(&array_replica),
        ));

        // ── Array CRDT inbound receive path (non-wasm only) ───────────────────
        let array_catchup =
            Arc::new(crate::sync::array::CatchupTracker::load(Arc::clone(storage)).await?);

        let array_apply_engine = Arc::new(
            crate::sync::array::LiteApplyEngine::new(
                Arc::clone(storage),
                Arc::clone(array_state),
                Arc::clone(&array_schemas),
                Arc::clone(array_outbound.op_log()),
            )
            .await,
        );
        let array_inbound = Arc::new(crate::sync::array::ArrayInbound::new(
            array_apply_engine,
            Arc::clone(&array_schemas),
            array_replica,
            Arc::clone(array_outbound.pending()),
            array_catchup,
        ));

        let array_outbound_writer = sync_enabled.then(|| Arc::clone(&array_outbound));
        Ok(ArraySyncState {
            array_schemas,
            array_outbound,
            array_outbound_writer,
            array_inbound,
        })
    }
}
