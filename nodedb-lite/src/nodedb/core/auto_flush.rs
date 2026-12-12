// SPDX-License-Identifier: Apache-2.0

//! `NodeDbLite::start_auto_flush` — durable background flush task.

use std::sync::{Arc, Weak};
use std::time::Duration;

use crate::storage::engine::StorageEngine;

use super::types::NodeDbLite;

impl<S: StorageEngine> NodeDbLite<S> {
    /// Start a background task that calls the global `flush()` every
    /// `interval_ms` milliseconds, bounding the data-loss window uniformly
    /// across all engines (KV buffer, vector id-map, CRDT deltas, CSR graph,
    /// spatial, FTS).
    ///
    /// # Durability contract
    ///
    /// `await`-ing a write operation (e.g. `kv_put`, `vector_insert`) returning
    /// `Ok` does NOT guarantee on-disk durability. Durability is bounded by
    /// `interval_ms`. For guaranteed durability, call `flush()` explicitly after
    /// writes.
    ///
    /// # Usage
    ///
    /// The `open*` constructors already start this task from
    /// [`LiteConfig::auto_flush_ms`](crate::config::LiteConfig::auto_flush_ms).
    /// A database opened with `auto_flush_ms: 0` starts none, and this call
    /// starts it later:
    ///
    /// ```ignore
    /// let config = LiteConfig { auto_flush_ms: 0, ..LiteConfig::default() };
    /// let db = NodeDbLite::open_with_config(storage, config).await?;
    /// assert!(db.start_auto_flush(5_000));
    /// ```
    ///
    /// One flush task runs per database. A call while one runs spawns
    /// nothing and returns `false`, and the running task keeps its interval.
    /// Returns `true` when this call started the task. Opening with
    /// `auto_flush_ms: 0` and never calling this leaves every flush to the
    /// caller.
    ///
    /// # Task lifecycle
    ///
    /// The task is registered with the database's task registry, so
    /// [`NodeDbLite::shutdown`](crate::NodeDbLite::shutdown) stops it before
    /// the host drops its async runtime. It also holds a `Weak` reference, so
    /// a database dropped without a shutdown still ends the loop at its next
    /// tick rather than keeping the database alive.
    ///
    /// # Disabling
    ///
    /// Pass `interval_ms = 0` to skip spawning entirely (auto-flush disabled).
    /// The call then returns `false`.
    pub fn start_auto_flush(self: &Arc<Self>, interval_ms: u64) -> bool {
        if interval_ms == 0 {
            return false;
        }

        let weak: Weak<Self> = Arc::downgrade(self);
        let period = Duration::from_millis(interval_ms);

        self.tasks
            .start_unique(crate::tasks::TaskKind::AutoFlush, move |stop| {
                Self::spawn_auto_flush(weak, period, stop)
            })
    }

    /// Spawn the flush loop over `weak`, ticking every `period`.
    fn spawn_auto_flush(
        weak: Weak<Self>,
        period: Duration,
        mut stop: crate::tasks::StopSignal,
    ) -> crate::runtime::TaskHandle {
        crate::runtime::spawn(async move {
            let mut ticker = crate::runtime::interval(period);
            // A flush that outlasts its own period must not be followed by the
            // ticks it missed, back to back. Each pass takes the `crdt` lock,
            // so a burst of them is a stretch of wall time in which no CRDT
            // read can be scheduled — the shape a large store degenerated into
            // once a single flush took longer than `interval_ms`.
            ticker.delay_missed_ticks();
            // Consume the first tick so the initial period elapses before the
            // first flush (matches Tokio's immediate-first-tick semantics on
            // native; on WASM the first tick already waits one period).
            ticker.tick().await;

            loop {
                if !stop.tick_or_stop(&mut ticker).await {
                    break;
                }

                let db = match weak.upgrade() {
                    Some(db) => db,
                    None => break,
                };

                if db.is_dirty()
                    && let Err(e) = db.flush().await
                {
                    tracing::warn!(error = %e, "auto-flush failed");
                }

                // Drop the strong Arc before the next tick so the loop does
                // not keep the database alive between ticks.
                drop(db);
            }
        })
    }
}
