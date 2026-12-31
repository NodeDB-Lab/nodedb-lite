// SPDX-License-Identifier: Apache-2.0

//! CRDT sync gate, pending-delta bookkeeping, remote-delta import/apply, and
//! background sync startup.

#[cfg(all(feature = "sql", feature = "graph"))]
use std::collections::BTreeSet;
use std::sync::Arc;

use nodedb_types::error::{NodeDbError, NodeDbResult};

#[cfg(all(feature = "sql", feature = "graph"))]
use crate::engine::crdt::engine::CrdtUnitWrite;
#[cfg(all(feature = "sql", feature = "graph"))]
use crate::engine::fts::coordinator::TextMutationPermit;
use crate::nodedb::RemoteRow;
use crate::nodedb::core::types::{NodeDbLite, SyncGate};
#[cfg(all(feature = "sql", feature = "graph"))]
use crate::nodedb::graph_edges::EdgeWriteGuard;
use crate::nodedb::lock_ext::LockExt;
#[cfg(all(feature = "sql", feature = "graph"))]
use crate::query::document_ops::history_writes::HistoryWrite;
#[cfg(all(feature = "sql", feature = "graph"))]
use crate::query::document_ops::remote_intervals;
use crate::storage::engine::StorageEngine;
use nodedb_types::sync::wire::RowValidInterval;

#[cfg(all(feature = "sql", feature = "graph"))]
use crate::nodedb::graph_edges::{check_remote_edge_key, remote_edge_prior};

impl<S: StorageEngine> NodeDbLite<S> {
    /// Install a per-document [`SyncGate`]. Documents the gate rejects are kept
    /// local-only (excluded from CRDT delta, FTS, and vector sync channels).
    pub fn set_sync_gate(&self, gate: Arc<dyn SyncGate>) {
        let mut slot = self
            .sync_gate
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        *slot = Some(gate);
    }

    /// Whether a document write may be synced. `true` when no gate is
    /// installed.
    ///
    /// The CRDT engine applies the store's mode on top of this answer. In
    /// local-only mode (`sync_enabled == false`) no write queues a delta,
    /// whatever the gate returns.
    pub(crate) fn should_sync_doc(
        &self,
        collection: &str,
        fields: &std::collections::HashMap<String, nodedb_types::Value>,
    ) -> bool {
        let gate = self
            .sync_gate
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone();
        gate.as_ref()
            .map(|gate| gate.should_sync(collection, fields))
            .unwrap_or(true)
    }

    /// Access pending CRDT deltas (for sync client).
    pub fn pending_crdt_deltas(
        &self,
    ) -> NodeDbResult<Vec<crate::engine::crdt::engine::PendingDelta>> {
        let crdt = self.crdt.lock_or_recover();
        Ok(crdt.pending_deltas().to_vec())
    }

    /// Acknowledge synced deltas (called after Origin ACK).
    pub fn acknowledge_deltas(&self, acked_id: u64) -> NodeDbResult<()> {
        self.require_writable("acknowledge_deltas")?;
        let mut crdt = self.crdt.lock_or_recover();
        crdt.acknowledge(acked_id);
        Ok(())
    }

    /// Assign a stable stream seq to a pending CRDT delta (first-send only).
    ///
    /// No-op if the delta already has a non-zero seq. Called by the sync
    /// transport to ensure the same seq is reused on reconnect re-sends.
    pub fn set_crdt_pending_delta_seq(&self, mutation_id: u64, seq: u64) -> NodeDbResult<()> {
        self.require_writable("set_crdt_pending_delta_seq")?;
        let mut crdt = self.crdt.lock_or_recover();
        crdt.set_pending_delta_seq(mutation_id, seq);
        Ok(())
    }

    /// Import remote deltas from Origin into `collection`'s Loro document.
    ///
    /// The collection must be supplied by the caller: each collection has its
    /// own document, and the update bytes alone do not identify which one.
    ///
    /// The update is staged in a private fork of the collection. The fork,
    /// its history versions and its derived indexes commit in one storage
    /// batch, and the fork replaces the live document only after that commit.
    /// A failed commit leaves the live document unchanged.
    ///
    /// Each row the import changed gains a history version when the
    /// collection keeps history. The version takes the stored interval
    /// `row_intervals` names for its row. A row the import writes live with
    /// no named interval fails the import. A re-delivered delta changes no
    /// row and adds no version.
    pub async fn import_remote_deltas(
        &self,
        collection: &str,
        data: &[u8],
        row_intervals: &[RowValidInterval],
    ) -> NodeDbResult<()> {
        #[cfg(all(feature = "sql", feature = "graph"))]
        {
            let guard = self.fts_state.admit_mutation().await?;
            let edge_gate = self.edge_unit_handles().remote_edge_gate(collection).await;
            let result = self
                .import_remote_deltas_admitted(
                    guard.permit(),
                    edge_gate,
                    collection,
                    data,
                    row_intervals,
                )
                .await;
            guard.finish(result)
        }
        #[cfg(not(all(feature = "sql", feature = "graph")))]
        {
            let _ = (collection, data, row_intervals);
            Err(crate::error::LiteError::EngineNotCompiled {
                engine: "sql",
                feature: "sql",
            }
            .into())
        }
    }

    /// `edge_gate` holds the graph collection's edge gate until the import's
    /// batch resolves.
    #[cfg(all(feature = "sql", feature = "graph"))]
    async fn import_remote_deltas_admitted(
        &self,
        permit: &TextMutationPermit,
        edge_gate: Option<EdgeWriteGuard>,
        collection: &str,
        data: &[u8],
        row_intervals: &[RowValidInterval],
    ) -> NodeDbResult<()> {
        let mut history = HistoryWrite::begin(&self.query_engine, permit, collection).await?;
        let changed = {
            let mut crdt = self.crdt.lock_or_recover();
            history.import_remote(&mut crdt, collection, data)?
        };
        let changed: BTreeSet<String> = changed.into_iter().collect();
        // The CSR takes the imported edges as the batch's last publication step.
        let edges = self.edge_unit_handles();
        let (refresh, outcome) =
            edges.remote_edge_publication(edges.remote_edge_delta(collection, &changed), edge_gate);
        history
            .record_remote_then(
                &self.query_engine,
                collection,
                &remote_intervals::row_intervals(row_intervals),
                refresh,
            )
            .await?;
        Ok(outcome.into_result()?)
    }

    /// Apply a server-originated row post-image from Origin.
    ///
    /// Unlike [`Self::import_remote_deltas`], the payload here is a
    /// MessagePack row image rather than Loro update bytes. Origin sends it
    /// for writes that have no client-authored CRDT operation to replicate
    /// (SQL DML, DDL-managed system rows). [`RemoteRow::Delete`] removes the
    /// row.
    ///
    /// A KV collection's row is the `{key, value…}` row every KV read
    /// returns. It lands in the KV store as the body a local write of the
    /// same row stores. A KV row keeps no history, so its interval is unread.
    /// Any other collection's row lands in its Loro document, and its
    /// history version takes the interval the upsert names.
    ///
    /// Neither write reaches the outbound queue: the write came FROM Origin,
    /// so pushing it back echoes it into a loop.
    pub async fn apply_remote_row(
        &self,
        collection: &str,
        document_id: &str,
        row: RemoteRow<'_>,
    ) -> NodeDbResult<()> {
        #[cfg(all(feature = "sql", feature = "graph"))]
        {
            let guard = self.fts_state.admit_mutation().await?;
            let edge_gate = self.edge_unit_handles().remote_edge_gate(collection).await;
            let result = async {
                if self.is_kv_collection(collection).await? {
                    let (payload, delete) = match row {
                        RemoteRow::Upsert { payload, .. } => (payload, false),
                        RemoteRow::Delete => (&[][..], true),
                    };
                    return self
                        .kv_apply_remote_row(collection, document_id, payload, delete)
                        .await;
                }
                self.apply_remote_document_row(
                    guard.permit(),
                    edge_gate,
                    collection,
                    document_id,
                    row,
                )
                .await
            }
            .await;
            guard.finish(result)
        }
        #[cfg(not(all(feature = "sql", feature = "graph")))]
        {
            let _ = (collection, document_id, row);
            Err(crate::error::LiteError::EngineNotCompiled {
                engine: "sql",
                feature: "sql",
            }
            .into())
        }
    }

    /// Apply a remote row post-image to `collection`'s Loro document.
    ///
    /// The row is staged in a private fork and commits with its history
    /// version and derived indexes in one storage batch, as a local write
    /// does. A failed commit leaves the live document unchanged. The row
    /// gains a version when the post-image differs from the live row, or
    /// when Origin moved its interval. Origin already judged the row, so no
    /// local unique index refuses it. `edge_gate` holds the graph
    /// collection's edge gate until the batch resolves.
    #[cfg(all(feature = "sql", feature = "graph"))]
    async fn apply_remote_document_row(
        &self,
        permit: &TextMutationPermit,
        edge_gate: Option<EdgeWriteGuard>,
        collection: &str,
        document_id: &str,
        row: RemoteRow<'_>,
    ) -> NodeDbResult<()> {
        use crate::nodedb::convert::{decode_document_fields, loro_fields};
        use crate::query::document_ops::field_rules::PreparedFields;
        use nodedb_types::value::Value;

        // Origin writes a row post-image as a native tagged object, or as a
        // plain msgpack map. Either keeps every field's type.
        let mut named = remote_intervals::RowIntervals::new();
        let (fields, crdt_bytes, remote_interval) = if let RemoteRow::Upsert {
            payload,
            valid_from_ms,
            valid_until_ms,
            crdt_bytes,
        } = row
        {
            named.insert(document_id.to_owned(), (valid_from_ms, valid_until_ms));
            let fields = decode_document_fields(payload).map_err(|e| {
                NodeDbError::serialization(
                    "msgpack",
                    format!("row push for '{collection}'/'{document_id}': {e}"),
                )
            })?;
            if collection.starts_with("__edges__") {
                let text = |name: &str| match fields.get(name) {
                    Some(Value::String(value)) => Some(value.clone()),
                    _ => None,
                };
                if let (Some(src), Some(label), Some(dst)) =
                    (text("src"), text("label"), text("dst"))
                {
                    check_remote_edge_key(collection, document_id, &(src, label, dst))?;
                }
            }
            // Origin already judged the row against its declared fields.
            (
                Some(PreparedFields::derived(fields)),
                crdt_bytes,
                (valid_from_ms, valid_until_ms),
            )
        } else {
            (None, None, (i64::MIN, i64::MAX))
        };
        let loro_owned = fields.as_ref().map(loro_fields).transpose()?;
        let mut history = HistoryWrite::begin(&self.query_engine, permit, collection).await?;
        let prior_edge = {
            let mut crdt = self.crdt.lock_or_recover();
            let prior_edge = remote_edge_prior(&crdt, collection, document_id);
            let base =
                loro_owned.map(|fs| fs.into_iter().map(|(k, v)| (k.to_owned(), v)).collect());
            let (effective_owned, local_interval) =
                crdt.merge_remote_with_pending(collection, document_id, base, remote_interval)?;
            if let Some(interval) = local_interval {
                named.insert(document_id.to_owned(), interval);
            }
            let effective_refs: Option<Vec<(&str, loro::LoroValue)>> = effective_owned
                .as_ref()
                .map(|fs| fs.iter().map(|(k, v)| (k.as_str(), v.clone())).collect());
            let write = match &effective_refs {
                Some(refs) => CrdtUnitWrite::Upsert(refs),
                None => CrdtUnitWrite::Delete,
            };
            history.apply_remote_with_crdt(
                &mut crdt,
                collection,
                &[(document_id, write)],
                crdt_bytes,
            )?;
            prior_edge
        };
        // The row came from Origin, so nothing is staged back to it. The CSR
        // takes its edge as the batch's last publication step.
        let edges = self.edge_unit_handles();
        let (refresh, outcome) = edges.remote_edge_publication(
            edges.remote_edge_row(collection, document_id, prior_edge),
            edge_gate,
        );
        history
            .record_remote_then(&self.query_engine, collection, &named, refresh)
            .await?;
        Ok(outcome.into_result()?)
    }

    /// Reject a specific delta, rolling its row back to the state before it.
    ///
    /// The rollback, the row's history version and its derived index entries
    /// commit in one storage batch, and the delta then leaves the pending
    /// queue. A failed commit leaves the row and the queue unchanged. An id
    /// no pending delta has changes nothing.
    pub async fn reject_delta(&self, mutation_id: u64) -> NodeDbResult<()> {
        #[cfg(feature = "sql")]
        {
            let guard = self.fts_state.admit_mutation().await?;
            let result = crate::query::document_ops::reject_rollback::roll_back_rejected(
                &self.query_engine,
                guard.permit(),
                mutation_id,
            )
            .await
            .map(|_| ())
            .map_err(NodeDbError::from);
            guard.finish(result)
        }
        #[cfg(not(feature = "sql"))]
        {
            let _ = mutation_id;
            Err(crate::error::LiteError::EngineNotCompiled {
                engine: "sql",
                feature: "sql",
            }
            .into())
        }
    }

    /// Start background sync to Origin.
    ///
    /// Spawns a task that connects to the Origin WebSocket endpoint, pushes
    /// pending deltas, and receives shape updates, reconnecting on its own.
    ///
    /// Returns immediately — the sync runs in the background. Returns `None`
    /// when sync is already running on this database. A second loop pushes
    /// the same deltas twice, and [`stop_sync`](Self::stop_sync) stops only
    /// one of the two.
    ///
    /// A read-only database refuses with [`LiteError::ReadOnly`]: sync
    /// applies Origin's writes to the store.
    ///
    /// [`LiteError::ReadOnly`]: crate::LiteError::ReadOnly
    ///
    /// The task is registered with the database, so `stop_sync` and
    /// [`shutdown`](Self::shutdown) both stop it.
    ///
    /// Requires the `sync` feature.
    #[cfg(all(not(target_arch = "wasm32"), feature = "sync"))]
    pub fn start_sync(
        self: &Arc<Self>,
        config: crate::sync::SyncConfig,
    ) -> NodeDbResult<Option<Arc<crate::sync::SyncClient>>> {
        self.require_writable("start_sync")?;
        if !config.allow_unauthenticated_trust_mode
            && config.jwt_token.is_empty()
            && config.token_provider.is_none()
        {
            return Err(NodeDbError::config(
                "sync requires a non-empty JWT token or token_provider \
                 (enable trust mode via SyncConfig::with_trust_mode(true))",
            ));
        }

        let client = Arc::new(
            crate::sync::SyncClient::new(config)
                .with_shared_shape_lock(Arc::clone(&self.shape_lock)),
        );
        let delegate: Arc<dyn crate::sync::SyncDelegate> = Arc::clone(self) as _;
        let client_clone = Arc::clone(&client);
        let started = self
            .tasks
            .start_unique(crate::tasks::TaskKind::Sync, move |mut stop| {
                crate::runtime::spawn(async move {
                    // `run_sync_loop` reconnects forever and has no exit of its
                    // own, so the stop signal is what ends it. Racing the two
                    // cancels the loop at its current await point, which is
                    // why the transport aborts its own children on drop rather
                    // than relying on the normal return path.
                    tokio::select! {
                        _ = crate::sync::run_sync_loop(client_clone, delegate) => {}
                        _ = stop.stopped() => {}
                    }
                })
            });
        if started {
            *self.sync_client.lock_or_recover() = Some(Arc::clone(&client));
            Ok(Some(client))
        } else {
            Ok(None)
        }
    }

    /// Stop background sync, leaving the database open and usable.
    ///
    /// Returns `true` when sync was running. Sync can be restarted afterwards
    /// with a fresh [`start_sync`](Self::start_sync) — the reconnect-with-a-
    /// new-token path.
    ///
    /// Requires the `sync` feature.
    #[cfg(all(not(target_arch = "wasm32"), feature = "sync"))]
    pub async fn stop_sync(&self) -> bool {
        let stopped = self.tasks.stop(crate::tasks::TaskKind::Sync).await;
        *self.sync_client.lock_or_recover() = None;
        stopped
    }

    /// Return the active [`SyncClient`](crate::sync::SyncClient) if background sync is running.
    ///
    /// Requires the `sync` feature.
    #[cfg(all(not(target_arch = "wasm32"), feature = "sync"))]
    pub fn sync_client(&self) -> Option<Arc<crate::sync::SyncClient>> {
        self.sync_client.lock_or_recover().clone()
    }

    /// Subscribe to a sync shape, persisting its definition and queueing
    /// `ShapeSubscribe` if sync is active.
    ///
    /// Requires the `sync` feature.
    #[cfg(all(not(target_arch = "wasm32"), feature = "sync"))]
    pub async fn subscribe_shape(
        &self,
        shape: nodedb_types::sync::shape::ShapeDefinition,
    ) -> NodeDbResult<()> {
        self.require_writable("subscribe_shape")?;
        let _guard = self.shape_lock.lock().await;
        crate::nodedb::sync_delegate::catch_up_impl::persist_one_shape(self, &shape).await?;
        if let Some(client) = self.sync_client() {
            client.subscribe_shape(shape).await;
        }
        Ok(())
    }

    /// Unsubscribe from a sync shape, removing its persisted definition and
    /// queueing `ShapeUnsubscribe` if sync is active. Returns whether the shape
    /// was subscribed.
    ///
    /// Requires the `sync` feature.
    #[cfg(all(not(target_arch = "wasm32"), feature = "sync"))]
    pub async fn unsubscribe_shape(&self, shape_id: &str) -> NodeDbResult<bool> {
        self.require_writable("unsubscribe_shape")?;
        let _guard = self.shape_lock.lock().await;
        let removed_persisted =
            crate::nodedb::sync_delegate::catch_up_impl::delete_one_shape(self, shape_id).await?;
        let removed_live = match self.sync_client() {
            Some(client) => client.unsubscribe_shape(shape_id).await,
            None => false,
        };
        Ok(removed_persisted || removed_live)
    }
}

#[cfg(test)]
#[path = "remote_row_tests.rs"]
mod remote_row_tests;
