// SPDX-License-Identifier: Apache-2.0

//! `NodeDbLite::start_auto_compact` — background storage-compaction task.

use std::sync::{Arc, Weak};
use std::time::Duration;

use crate::storage::engine::StorageEngine;

use super::types::NodeDbLite;

impl<S: StorageEngine> NodeDbLite<S> {
    /// Start a background task that compacts the database every
    /// `interval_ms` milliseconds, reclaiming dead pages and truncating the
    /// backing file so on-disk growth stays bounded.
    ///
    /// # When to use
    ///
    /// Compaction is opt-in and unnecessary for most workloads. Enable it when
    /// writing one commit per entry. Without it the pagedb deferred-free list
    /// accumulates and the file grows without bound.
    ///
    /// # What a tick does
    ///
    /// Each tick runs the vector pass of [`compact`](Self::compact) when some
    /// graph holds a soft-deleted node. It then reads the store's
    /// [`garbage_estimate`](crate::StorageEngine::garbage_estimate). The
    /// storage pass runs only when the free pages reach one in four of the
    /// allocated pages. Below that, ordinary commits reuse the free pages, and
    /// the tick skips the repack. An explicit `compact()` ignores the ratio.
    /// Engines with nothing to compact (in-memory and test stores) report no
    /// free page, so every tick is a cheap no-op.
    ///
    /// # Cost vs. auto-flush
    ///
    /// A storage pass is heavier than a flush. It holds the writer lock and
    /// the reader gate while it repacks the B+ trees and truncates the file.
    /// It no-ops while a reader pins the reclaimable page range. Use a much
    /// larger interval than the flush interval: minutes, not seconds.
    ///
    /// # Usage
    ///
    /// The `open*` constructors already start this task from
    /// [`LiteConfig::auto_compact_ms`](crate::config::LiteConfig::auto_compact_ms),
    /// which defaults to 0 (disabled). Set that field to enable compaction:
    ///
    /// ```ignore
    /// let config = LiteConfig { auto_compact_ms: 300_000, ..LiteConfig::default() };
    /// let db = NodeDbLite::open_with_config(storage, config).await?;
    /// ```
    ///
    /// One compaction task runs per database. A call while one runs spawns
    /// nothing and returns `false`, and the running task keeps its interval.
    /// Returns `true` when this call started the task.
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
    /// Pass `interval_ms = 0` to skip spawning entirely (auto-compaction
    /// disabled — the default). The call then returns `false`. A manual
    /// `compact()` call works regardless.
    pub fn start_auto_compact(self: &Arc<Self>, interval_ms: u64) -> bool {
        if interval_ms == 0 {
            return false;
        }

        let weak: Weak<Self> = Arc::downgrade(self);
        let period = Duration::from_millis(interval_ms);

        self.tasks
            .start_unique(crate::tasks::TaskKind::AutoCompact, move |stop| {
                Self::spawn_auto_compact(weak, period, stop)
            })
    }

    /// Spawn the compaction loop over `weak`, ticking every `period`.
    fn spawn_auto_compact(
        weak: Weak<Self>,
        period: Duration,
        mut stop: crate::tasks::StopSignal,
    ) -> crate::runtime::TaskHandle {
        crate::runtime::spawn(async move {
            let mut ticker = crate::runtime::interval(period);
            // A compaction that outlasts its own period must not be followed by
            // the ticks it missed, back to back — repacking is the heavier of
            // the two periodic tasks, so a burst of it is worse.
            ticker.delay_missed_ticks();
            // Consume the first tick so the initial period elapses before the
            // first compaction (matches Tokio's immediate-first-tick semantics
            // on native; on WASM the first tick already waits one period).
            ticker.tick().await;

            loop {
                if !stop.tick_or_stop(&mut ticker).await {
                    break;
                }

                let db = match weak.upgrade() {
                    Some(db) => db,
                    None => break,
                };

                match db.auto_compact_pass().await {
                    Ok(Some(outcome)) => {
                        tracing::debug!(
                            reclaimed_pages = outcome.reclaimed_pages,
                            segments_repacked = outcome.segments_repacked,
                            file_bytes_freed = outcome.file_bytes_freed,
                            vector_nodes_removed = outcome.vector_nodes_removed,
                            "auto-compact ran"
                        );
                    }
                    Ok(None) => {}
                    Err(e) => {
                        tracing::warn!(error = %e, "auto-compact failed");
                    }
                }

                // Drop the strong Arc before the next tick so the loop does not
                // keep the database alive between ticks.
                drop(db);
            }
        })
    }
}
