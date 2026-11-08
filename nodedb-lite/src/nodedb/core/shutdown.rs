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
    /// Idempotent, and safe on a database that started no tasks. It does not
    /// flush: what is in memory at shutdown is still in memory, so call
    /// [`flush`](Self::flush) first when the data must be durable.
    pub async fn shutdown(&self) {
        #[cfg(not(target_arch = "wasm32"))]
        self.seal_sync_durability();
        self.fts_state.commits.signal_close();
        self.tasks.signal_shutdown();
        self.fts_state.commits.drain().await;
        #[cfg(not(target_arch = "wasm32"))]
        {
            if let Some(queue) = &self.vector_outbound {
                queue.seal_and_drain().await;
            }
            if let Some(queue) = &self.fts_outbound {
                queue.seal_and_drain().await;
            }
            self.stream_seq.seal_and_drain().await;
        }
        self.tasks.shutdown().await;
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
