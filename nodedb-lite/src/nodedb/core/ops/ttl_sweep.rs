// SPDX-License-Identifier: Apache-2.0

//! `NodeDbLite::start_kv_ttl_sweep` — background KV TTL expiration task.

use std::sync::{Arc, Weak};
use std::time::Duration;

use crate::nodedb::collection::kv_ttl::DEFAULT_KV_TTL_SWEEP_BATCH;
use crate::nodedb::core::types::NodeDbLite;
use crate::storage::engine::StorageEngine;

/// Maximum bounded scan batches executed per sweep tick so background expiry
/// cannot starve foreground reads or writes on large KV namespaces.
const MAX_TTL_SWEEP_BATCHES_PER_TICK: usize = 4;

impl<S: StorageEngine> NodeDbLite<S> {
    /// Start a background task that removes expired KV entries in bounded
    /// batches every `interval_ms` milliseconds.
    ///
    /// Pass `interval_ms = 0` to disable background sweeps (returns `false`).
    /// One sweep task runs per database; a second call while one is live
    /// returns `false`.
    pub fn start_kv_ttl_sweep(self: &Arc<Self>, interval_ms: u64) -> bool {
        if interval_ms == 0 {
            return false;
        }

        let weak: Weak<Self> = Arc::downgrade(self);
        let period = Duration::from_millis(interval_ms);

        self.tasks
            .start_unique(crate::tasks::TaskKind::KvTtlSweep, move |stop| {
                Self::spawn_kv_ttl_sweep(weak, period, stop)
            })
    }

    fn spawn_kv_ttl_sweep(
        weak: Weak<Self>,
        period: Duration,
        mut stop: crate::tasks::StopSignal,
    ) -> crate::runtime::TaskHandle {
        crate::runtime::spawn(async move {
            let mut ticker = crate::runtime::interval(period);
            ticker.delay_missed_ticks();
            // Consume the immediate first tick so one period elapses before sweeping.
            if !stop.tick_or_stop(&mut ticker).await {
                return;
            }
            let mut cursor: Option<Vec<u8>> = None;

            loop {
                if !stop.tick_or_stop(&mut ticker).await {
                    break;
                }

                let db = match weak.upgrade() {
                    Some(db) => db,
                    None => break,
                };

                let mut removed_total = 0usize;
                for _ in 0..MAX_TTL_SWEEP_BATCHES_PER_TICK {
                    if stop.is_stopping() {
                        break;
                    }
                    match db
                        .kv_sweep_expired_step(cursor.as_deref(), DEFAULT_KV_TTL_SWEEP_BATCH)
                        .await
                    {
                        Ok((removed, next)) => {
                            removed_total = removed_total.saturating_add(removed);
                            cursor = next;
                            if cursor.is_none() {
                                break;
                            }
                        }
                        Err(e) => {
                            tracing::warn!(error = %e, "background KV TTL sweep failed");
                            break;
                        }
                    }
                }
                if removed_total > 0 {
                    tracing::debug!(removed = removed_total, "background KV TTL sweep ran");
                }

                drop(db);
            }
        })
    }
}
