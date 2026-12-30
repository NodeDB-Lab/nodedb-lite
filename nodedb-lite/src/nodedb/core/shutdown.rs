// SPDX-License-Identifier: Apache-2.0

//! `NodeDbLite::shutdown` — stop every background task this database started.

use crate::storage::engine::StorageEngine;

use super::types::NodeDbLite;

impl<S: StorageEngine> NodeDbLite<S> {
    /// Stop every background task this database started, and wait for them.
    ///
    /// Call this before dropping the async runtime the database was opened on.
    /// Auto-flush, auto-compact and the sync loop each outlive the call that
    /// started them; a runtime torn down while one is still polling takes the
    /// task down mid-poll, which on a native runtime has crashed the process.
    ///
    /// Call it also before reopening the same store in-process. A background
    /// flush in flight holds the database, and so the store, open past the
    /// drop of the last handle, and the reopen fails with `AlreadyOpen`.
    ///
    /// Each task is signalled first and leaves its loop at a point it chose.
    /// One that ignores the signal past
    /// [`TASK_STOP_TIMEOUT`](crate::tasks::TASK_STOP_TIMEOUT) is aborted.
    /// Admitted search DDL completes before this returns.
    ///
    /// Dropping this handle signals closure without waiting. Owned commits finish on the live runtime.
    /// Use this method before reopening storage or stopping the runtime.
    ///
    /// Idempotent on databases without tasks. Healthy buffered KV writes flush before source closure.
    /// Call [`flush`](Self::flush) first to persist other buffered engine state.
    pub async fn shutdown(&self) {
        #[cfg(not(target_arch = "wasm32"))]
        self.seal_sync_durability();
        self.tasks.signal_shutdown();
        let kv_order = match crate::query::kv_ops::source::order(
            &self.kv_local,
            &self.fts_state.commits,
        )
        .await
        {
            Ok(order) => {
                if let Err(error) = self.kv_flush_ordered(std::sync::Arc::clone(&order)).await {
                    tracing::error!(%error, "shutdown KV flush returned an error; unresolved buffered writes remain unpublished");
                }
                Some(order)
            }
            Err(error) => {
                tracing::debug!(%error, "source admission unavailable; shutdown skips new KV flush work");
                None
            }
        };
        self.fts_state.commits.signal_close();
        drop(kv_order);
        self.fts_state.commits.drain().await;
        #[cfg(not(target_arch = "wasm32"))]
        {
            if let Some(queue) = &self.vector_outbound {
                queue.seal_and_drain().await;
            }
            if let Some(queue) = &self.fts_outbound {
                queue.seal_and_drain().await;
            }
            if let Some(queue) = &self.spatial_outbound {
                queue.seal_and_drain().await;
            }
            if let Some(queue) = &self.columnar_outbound {
                queue.seal_and_drain().await;
            }
            if let Some(queue) = &self.timeseries_outbound {
                queue.seal_and_drain().await;
            }
            if let Some(queue) = &self.kv_outbound {
                queue.seal_and_drain().await;
            }
            self.stream_seq.seal_and_drain().await;
        }
        self.tasks.shutdown().await;
        #[cfg(all(not(target_arch = "wasm32"), feature = "sync"))]
        {
            use crate::nodedb::lock_ext::LockExt;
            *self.sync_client.lock_or_recover() = None;
        }
        if let Err(error) = self.fts_state.admit_shutdown_exclusive().await {
            tracing::error!(%error, "source shutdown admission unavailable");
        }
    }

    #[cfg(not(target_arch = "wasm32"))]
    fn seal_sync_durability(&self) {
        if let Some(queue) = &self.vector_outbound {
            queue.seal();
        }
        if let Some(queue) = &self.fts_outbound {
            queue.seal();
        }
        if let Some(queue) = &self.spatial_outbound {
            queue.seal();
        }
        if let Some(queue) = &self.columnar_outbound {
            queue.seal();
        }
        if let Some(queue) = &self.timeseries_outbound {
            queue.seal();
        }
        if let Some(queue) = &self.kv_outbound {
            queue.seal();
        }
        self.stream_seq.seal();
    }
}

impl<S: StorageEngine> Drop for NodeDbLite<S> {
    fn drop(&mut self) {
        // Owned source tasks retain storage until their batch resolves. Closing
        // releases quarantined candidates without aborting an in-flight batch.
        #[cfg(not(target_arch = "wasm32"))]
        self.seal_sync_durability();
        self.fts_state.commits.signal_close();
        self.tasks.signal_shutdown();
    }
}

#[cfg(all(test, not(target_arch = "wasm32"), feature = "sql"))]
#[path = "shutdown_tests.rs"]
mod tests;
