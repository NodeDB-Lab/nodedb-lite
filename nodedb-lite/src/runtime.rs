//! Platform-specific async runtime abstractions.
//!
//! NodeDB-Lite compiles for native (Tokio) and WASM (`wasm-bindgen-futures`).
//! This module provides a thin abstraction over the differences so engine
//! code doesn't need `#[cfg]` everywhere.
//!
//! **Native (iOS/Android/Desktop):** Tokio — `spawn`, `spawn_blocking`, `sleep`, `interval`.
//! **WASM (Browser):** `wasm-bindgen-futures` + `gloo-timers` — `spawn_local`, no blocking
//! threads, timer-backed sleep and interval.

use std::future::Future;
use std::time::Duration;

use crate::engine::fts::ordinal_admission::OrdinalAdmission;

/// Spawn a future on the runtime, returning a handle to the running task.
///
/// - Native: `tokio::spawn` (runs on Tokio thread pool, requires `Send`).
/// - WASM: `wasm_bindgen_futures::spawn_local` (runs on the microtask queue,
///   no `Send` requirement).
///
/// Ignoring the handle detaches the task: nothing can then stop it or wait for
/// it. Register it with [`crate::tasks::TaskRegistry`] instead, so database
/// shutdown can stop it before the runtime goes away.
#[cfg(not(target_arch = "wasm32"))]
pub fn spawn<F>(future: F) -> TaskHandle
where
    F: Future<Output = ()> + Send + 'static,
{
    TaskHandle {
        inner: tokio::spawn(future),
    }
}

#[cfg(target_arch = "wasm32")]
pub fn spawn<F>(future: F) -> TaskHandle
where
    F: Future<Output = ()> + 'static,
{
    wasm_bindgen_futures::spawn_local(future);
    TaskHandle
}

/// Handle to a task started by [`spawn`].
///
/// Native wraps a Tokio `JoinHandle`, so the task can be joined and, as a last
/// resort, aborted. WASM has neither primitive — `spawn_local` returns nothing
/// — so the handle is inert there and shutdown rests entirely on the
/// cooperative stop signal.
#[cfg(not(target_arch = "wasm32"))]
pub struct TaskHandle {
    inner: tokio::task::JoinHandle<()>,
}

#[cfg(target_arch = "wasm32")]
pub struct TaskHandle;

impl TaskHandle {
    /// Cancel the task at its next await point.
    ///
    /// The backstop for a task that does not observe its stop signal. Prefer
    /// the signal: abort drops the future wherever it happens to be suspended,
    /// which can be mid-write.
    pub fn abort(&self) {
        #[cfg(not(target_arch = "wasm32"))]
        {
            self.inner.abort();
        }
    }

    /// Whether the task has finished: it returned, panicked, or was aborted.
    ///
    /// Always `false` on WASM, which has no handle to ask. A WASM task that
    /// ends counts as running until the registry drops it.
    pub fn is_finished(&self) -> bool {
        #[cfg(not(target_arch = "wasm32"))]
        {
            self.inner.is_finished()
        }
        #[cfg(target_arch = "wasm32")]
        {
            false
        }
    }

    /// Wait for the task to finish, up to `timeout`.
    ///
    /// Returns `true` when the task finished, `false` on timeout — leaving the
    /// caller free to [`abort`](Self::abort) it. Always `true` on WASM, which
    /// has nothing to join.
    pub async fn join_within(&mut self, timeout: Duration) -> bool {
        #[cfg(not(target_arch = "wasm32"))]
        {
            tokio::select! {
                _ = &mut self.inner => true,
                _ = tokio::time::sleep(timeout) => false,
            }
        }
        #[cfg(target_arch = "wasm32")]
        {
            let _ = timeout;
            true
        }
    }
}

/// Run a blocking closure off the async runtime.
///
/// - Native: `tokio::task::spawn_blocking` — moves closure to the blocking pool.
/// - WASM: Runs synchronously (WASM has no blocking pool; callers must
///   ensure the closure is fast or use the async StorageEngine path).
#[cfg(not(target_arch = "wasm32"))]
pub async fn spawn_blocking<F, T>(f: F) -> Result<T, crate::error::LiteError>
where
    F: FnOnce() -> T + Send + 'static,
    T: Send + 'static,
{
    tokio::task::spawn_blocking(f)
        .await
        .map_err(|e| crate::error::LiteError::JoinError {
            detail: e.to_string(),
        })
}

#[cfg(target_arch = "wasm32")]
pub async fn spawn_blocking<F, T>(f: F) -> Result<T, crate::error::LiteError>
where
    F: FnOnce() -> T,
{
    // No blocking pool on WASM — run synchronously.
    // This is acceptable because:
    // 1. SQLite WASM operations are fast (in-memory or OPFS sync access)
    // 2. HNSW/CSR operations are CPU-bound but sub-millisecond for edge datasets
    Ok(f())
}

/// Sleep for a duration.
///
/// - Native: `tokio::time::sleep`.
/// - WASM: `gloo_timers::future::sleep` (backed by JS `setTimeout`).
#[cfg(not(target_arch = "wasm32"))]
pub async fn sleep(duration: Duration) {
    tokio::time::sleep(duration).await;
}

#[cfg(target_arch = "wasm32")]
pub async fn sleep(duration: Duration) {
    gloo_timers::future::sleep(duration).await;
}

/// A recurring interval timer.
///
/// Obtain one via [`interval`]. Call `.tick().await` to wait for each period.
///
/// On native the first `tick()` returns immediately (matches Tokio semantics).
/// On WASM the first `tick()` waits one full period. The primary consumer
/// (sync keepalive) tolerates either behaviour.
pub struct Interval {
    #[cfg(not(target_arch = "wasm32"))]
    inner: tokio::time::Interval,
    #[cfg(target_arch = "wasm32")]
    period: Duration,
}

impl Interval {
    /// Measure the next period from when this tick is consumed rather than
    /// from the schedule, so a slow consumer does not come back to a burst of
    /// catch-up ticks.
    ///
    /// Tokio's default replays every missed tick immediately. For a periodic
    /// task whose work can outlast its own period — a flush, say — that turns
    /// one slow pass into back-to-back passes with no gap between them, and the
    /// task never yields long enough for anything else to make progress. On
    /// WASM each tick already sleeps a full period after the previous one, so
    /// this is the behaviour there either way.
    pub fn delay_missed_ticks(&mut self) {
        #[cfg(not(target_arch = "wasm32"))]
        {
            self.inner
                .set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        }
    }

    /// Wait until the next tick.
    pub async fn tick(&mut self) {
        #[cfg(not(target_arch = "wasm32"))]
        {
            self.inner.tick().await;
        }
        #[cfg(target_arch = "wasm32")]
        {
            gloo_timers::future::sleep(self.period).await;
        }
    }
}

/// Create a recurring interval timer that ticks every `period`.
///
/// - Native: wraps `tokio::time::interval`; first tick is immediate.
/// - WASM: backed by `gloo_timers`; first tick waits one period.
pub fn interval(period: Duration) -> Interval {
    #[cfg(not(target_arch = "wasm32"))]
    {
        Interval {
            inner: tokio::time::interval(period),
        }
    }
    #[cfg(target_arch = "wasm32")]
    {
        Interval { period }
    }
}

/// Get the current timestamp in milliseconds since Unix epoch.
///
/// Platform-independent — works on native and WASM.
pub fn now_millis() -> u64 {
    #[cfg(not(target_arch = "wasm32"))]
    {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as u64
    }
    #[cfg(target_arch = "wasm32")]
    {
        // js_sys::Date::now() returns milliseconds since epoch as f64.
        js_sys::Date::now() as u64
    }
}

/// Get the current timestamp in milliseconds since Unix epoch, as `i64`.
///
/// Same clock as [`now_millis`] but signed, for valid-time fields, which stay
/// in milliseconds. System time is an ordinal: see [`next_system_ordinal`].
/// Platform-independent — works on native and WASM.
pub fn now_millis_i64() -> i64 {
    now_millis() as i64
}

/// The process-wide system-time clock. Every Lite engine stamps from it.
static SYSTEM_CLOCK: std::sync::LazyLock<nodedb_types::OrdinalClock> =
    std::sync::LazyLock::new(nodedb_types::OrdinalClock::new);

/// The next system-time ordinal: wall-clock nanoseconds since the Unix epoch.
///
/// Each value is strictly greater than every value returned before in this
/// process. Two writes in one nanosecond still get distinct version keys.
/// A cut `AS OF SYSTEM TIME <ms>` reads at `ms * 1e6 + 999_999`, the last
/// ordinal of that millisecond, as in Origin.
///
/// The draw takes proof of write admission. Admission serializes writes, so
/// ordinals follow commit order. A draw outside admission breaks that order.
/// The admission records the ordinal for its store's published clock.
pub(crate) fn next_system_ordinal(admission: OrdinalAdmission<'_>) -> i64 {
    let ordinal = SYSTEM_CLOCK.next_ordinal();
    admission.record(ordinal);
    ordinal
}

/// Reserve `count` consecutive system-time ordinals and return the first.
/// One statement stamps its rows from one run. The draw takes proof of write
/// admission, as [`next_system_ordinal`] does. The admission records the
/// last ordinal of the run.
pub(crate) fn reserve_system_ordinals(admission: OrdinalAdmission<'_>, count: usize) -> i64 {
    let first = SYSTEM_CLOCK.reserve(count);
    let span = i64::try_from(count.max(1)).unwrap_or(i64::MAX);
    admission.record(first.saturating_add(span - 1));
    first
}

/// Fold a caller-chosen ordinal into the clock and into `admission`.
/// Every later draw is above it.
pub(crate) fn observe_system_ordinal(admission: OrdinalAdmission<'_>, ordinal: i64) {
    SYSTEM_CLOCK.update_from_remote(ordinal);
    admission.record(ordinal);
}

/// The current ordinal, folded into the clock. Every later draw is above it.
/// A store's published clock starts here.
pub(crate) fn seal_system_ordinal() -> i64 {
    let now = system_ordinal_now();
    SYSTEM_CLOCK.update_from_remote(now);
    now
}

/// The system-time ordinal of the current instant, without advancing the
/// clock.
///
/// It reads the clock and stamps nothing. A write stamps a draw under
/// admission: [`next_system_ordinal`] or [`reserve_system_ordinals`].
pub(crate) fn system_ordinal_now() -> i64 {
    nodedb_types::wall_now_ns_i64().max(SYSTEM_CLOCK.peek())
}

/// Get the current timestamp in seconds since Unix epoch.
pub fn now_secs() -> u64 {
    now_millis() / 1000
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn spawn_blocking_works() {
        let result = spawn_blocking(|| 42).await.unwrap();
        assert_eq!(result, 42);
    }

    #[tokio::test]
    async fn spawn_blocking_string() {
        let result = spawn_blocking(|| "hello".to_string()).await.unwrap();
        assert_eq!(result, "hello");
    }

    #[tokio::test]
    async fn sleep_returns() {
        // Just verify it doesn't hang.
        sleep(Duration::from_millis(1)).await;
    }

    #[test]
    fn now_millis_nonzero() {
        let ts = now_millis();
        assert!(ts > 0, "timestamp should be nonzero on native");
    }

    /// System time is a strictly increasing nanosecond ordinal of the wall
    /// clock, as Origin issues it.
    #[test]
    fn system_ordinals_are_monotonic_nanoseconds() {
        let admission = OrdinalAdmission::for_tests();
        let first = next_system_ordinal(admission);
        let run = reserve_system_ordinals(admission, 3);
        let after = next_system_ordinal(admission);
        assert!(run > first && after > run + 2, "{first} < {run}..{after}");
        let ms = nodedb_types::ordinal_to_ms(after);
        let wall_ms = now_millis_i64();
        assert!((wall_ms - ms).abs() < 60_000, "ordinal {after} is in ns");
        assert!(system_ordinal_now() >= after);
    }

    fn recording_core() -> (
        std::sync::Arc<crate::storage::snapshot::SnapshotCore>,
        crate::storage::snapshot::OrdinalDraws,
    ) {
        let core = std::sync::Arc::new(crate::storage::snapshot::SnapshotCore::starting_at(0));
        let draws = crate::storage::snapshot::OrdinalDraws::new(std::sync::Arc::clone(&core));
        (core, draws)
    }

    #[test]
    fn reserve_records_the_last_ordinal_of_the_run() {
        let (core, draws) = recording_core();
        let first = reserve_system_ordinals(OrdinalAdmission::recording(&draws), 3);
        draws.publish();
        assert_eq!(core.horizon(), first + 2);
        let next = next_system_ordinal(OrdinalAdmission::recording(&draws));
        draws.publish();
        assert_eq!(core.horizon(), next);
    }

    #[test]
    fn observe_folds_a_fixed_ordinal() {
        let (core, draws) = recording_core();
        let fixed = system_ordinal_now() + 60_000_000_000;
        observe_system_ordinal(OrdinalAdmission::recording(&draws), fixed);
        draws.publish();
        assert_eq!(core.horizon(), fixed);
        let after = next_system_ordinal(OrdinalAdmission::for_tests());
        assert!(
            after > fixed,
            "a draw after the fold is above {fixed}: {after}"
        );
    }

    #[test]
    fn seal_puts_every_later_draw_above_it() {
        let sealed = seal_system_ordinal();
        assert!(next_system_ordinal(OrdinalAdmission::for_tests()) > sealed);
    }

    #[test]
    fn now_secs_reasonable() {
        let ts = now_secs();
        // Should be after 2024-01-01 (1704067200).
        assert!(ts > 1_704_067_200, "timestamp {ts} seems too old");
    }

    #[tokio::test]
    async fn interval_ticks_twice() {
        let mut iv = interval(Duration::from_millis(1));
        // First tick is immediate on native (Tokio semantics).
        iv.tick().await;
        // Second tick waits one period — should still resolve promptly.
        iv.tick().await;
    }

    #[tokio::test]
    async fn spawn_fires() {
        let (tx, rx) = tokio::sync::oneshot::channel();
        spawn(async move {
            let _ = tx.send(42);
        });
        let val = rx.await.unwrap();
        assert_eq!(val, 42);
    }
}
