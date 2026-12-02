//! Catchup-request helper: tracks the last-seen inbound HLC per array and
//! builds [`ArrayCatchupRequestMsg`] messages for the transport layer.
//!
//! # Persistence
//!
//! Each per-array `last_seen_hlc` is persisted under `Namespace::Meta` with
//! key `b"array.last_seen_hlc:{name}"`. [`CatchupTracker::load`] restores all
//! entries on startup so the first catchup request after a restart asks only
//! for ops the device has never seen.
//!
//! # Holds
//!
//! An op from Origin the array did not apply holds the array's mark, so no
//! later op moves it past the skipped op. Origin ends every catch-up with
//! `ArrayCatchupComplete`. The marker releases the holds the catch-up
//! covers and moves the mark to the HLC Origin streamed through. See
//! `catchup_holds` for which holds a marker releases.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use nodedb_array::sync::hlc::Hlc;
use nodedb_types::Namespace;
use nodedb_types::sync::wire::array::ArrayCatchupRequestMsg;

use super::catchup_holds::CatchupHolds;
use crate::error::LiteError;
use crate::storage::engine::StorageEngine;

/// Storage key prefix for per-array last-seen HLC entries.
const LAST_SEEN_PREFIX: &str = "array.last_seen_hlc:";

/// Storage key prefix for per-array catchup-needed flags.
const CATCHUP_NEEDED_PREFIX: &str = "array.catchup_needed:";

/// Storage key for a named array's last-seen HLC.
fn last_seen_key(array: &str) -> Vec<u8> {
    format!("{LAST_SEEN_PREFIX}{array}").into_bytes()
}

/// Storage key for a named array's catchup-needed flag.
fn catchup_needed_key(array: &str) -> Vec<u8> {
    format!("{CATCHUP_NEEDED_PREFIX}{array}").into_bytes()
}

/// Tracks the last successfully applied inbound HLC per array.
///
/// Used by the transport layer to populate catchup-request messages after
/// reconnect or when Origin's log GC horizon advances past the local log.
///
/// Thread-safe via an internal [`Mutex`].
pub struct CatchupTracker<S: StorageEngine> {
    storage: Arc<S>,
    state: Mutex<HashMap<String, Hlc>>,
    /// Arrays that need a full catchup on next connect.
    /// Set when Origin sends `ArrayRejectMsg::RetentionFloor`.
    catchup_needed: Mutex<std::collections::HashSet<String>>,
    /// The arrays whose high-water mark stays put, and the catch-ups that
    /// release them.
    holds: Mutex<CatchupHolds>,
    /// Monotonic identifier generator for outbound `ArrayCatchupRequestMsg`s.
    next_request_id: AtomicU64,
    /// Serializes every mutation with its storage write.
    ///
    /// A mutation updates memory under a `std::sync` guard, releases it, then
    /// awaits the storage write. Without this lock two writers can reorder
    /// their writes, and storage keeps an older HLC or flag than memory holds.
    write_lock: tokio::sync::Mutex<()>,
}

impl<S: StorageEngine> CatchupTracker<S> {
    /// Load all persisted `last_seen_hlc` entries from `Namespace::Meta`.
    ///
    /// Scans keys starting with `b"array.last_seen_hlc:"` and parses each
    /// 18-byte value as an [`Hlc`]. Returns an empty tracker if no entries
    /// are stored yet (first run or after a full wipe).
    pub async fn load(storage: Arc<S>) -> Result<Self, LiteError> {
        let prefix = LAST_SEEN_PREFIX.as_bytes();
        let pairs = storage.scan_prefix(Namespace::Meta, prefix).await?;

        let mut state = HashMap::new();
        for (key, value) in pairs {
            let name_bytes = &key[prefix.len()..];
            let name = std::str::from_utf8(name_bytes).map_err(|e| LiteError::Storage {
                detail: format!("catchup_tracker: non-UTF8 array name in storage: {e}"),
            })?;

            let hlc_arr: [u8; 18] = value.try_into().map_err(|v: Vec<u8>| LiteError::Storage {
                detail: format!(
                    "catchup_tracker: last_seen_hlc wrong length ({}) for '{name}'",
                    v.len()
                ),
            })?;
            state.insert(name.to_owned(), Hlc::from_bytes(&hlc_arr));
        }

        // Load catchup-needed flags.
        let needed_prefix = CATCHUP_NEEDED_PREFIX.as_bytes();
        let needed_pairs = storage.scan_prefix(Namespace::Meta, needed_prefix).await?;
        let mut catchup_needed = std::collections::HashSet::new();
        for (key, _) in needed_pairs {
            let name_bytes = &key[needed_prefix.len()..];
            if let Ok(name) = std::str::from_utf8(name_bytes) {
                catchup_needed.insert(name.to_owned());
            }
        }

        Ok(Self {
            storage,
            state: Mutex::new(state),
            catchup_needed: Mutex::new(catchup_needed),
            holds: Mutex::new(CatchupHolds::default()),
            next_request_id: AtomicU64::new(1),
            write_lock: tokio::sync::Mutex::new(()),
        })
    }

    /// Record that `hlc` has been successfully applied for `array`.
    ///
    /// Updates both the in-memory map and the durable storage entry.
    /// Only persists if `hlc` is strictly greater than the current last-seen
    /// value (monotonic advancement). A held mark does not move.
    pub async fn record(&self, array: &str, hlc: Hlc) -> Result<(), LiteError> {
        let _write = self.write_lock.lock().await;
        if self.is_held(array)? {
            return Ok(());
        }
        let advanced = {
            let mut state = self.state.lock().map_err(|_| LiteError::LockPoisoned)?;
            let current = state.get(array).copied().unwrap_or(Hlc::ZERO);
            if hlc > current {
                state.insert(array.to_owned(), hlc);
            }
            hlc > current
        };
        if !advanced {
            return Ok(());
        }
        self.storage
            .put(Namespace::Meta, &last_seen_key(array), &hlc.to_bytes())
            .await
    }

    /// Return the last-seen HLC for `array`, or [`Hlc::ZERO`] if unknown.
    ///
    /// [`Hlc::ZERO`] in a catchup request tells Origin to replay all history
    /// for the array from the beginning.
    pub fn last_seen(&self, array: &str) -> Hlc {
        self.state
            .lock()
            .ok()
            .and_then(|s| s.get(array).copied())
            .unwrap_or(Hlc::ZERO)
    }

    /// Hold the mark of `array`: an op from Origin for it did not apply. A
    /// catch-up that begins later asks Origin again for every op from the
    /// held mark, the skipped one included, and its end marker releases the
    /// hold.
    pub fn hold_mark(&self, array: &str) -> Result<(), LiteError> {
        self.holds()?.hold(array);
        Ok(())
    }

    /// Hold every array's mark: an array frame from Origin did not decode,
    /// and it names no array. Each array's next catch-up releases it.
    pub fn hold_every_mark(&self) -> Result<(), LiteError> {
        self.holds()?.hold_every();
        Ok(())
    }

    /// Record that the catch-up request for `array` with `request_id` is about to go out.
    pub fn catchup_sent(&self, array: &str, request_id: u64) -> Result<(), LiteError> {
        self.holds()?.begin(array, request_id);
        Ok(())
    }

    /// Start a new session: no catch-up request of the last session gets
    /// its end marker. Every hold stays until a catch-up of the new session
    /// releases it.
    pub fn begin_session(&self) -> Result<(), LiteError> {
        self.holds()?.begin_session();
        Ok(())
    }

    /// Apply the `ArrayCatchupComplete` of `array` with `request_id`, which
    /// streamed through `through`.
    ///
    /// When `request_id` matches an active started catch-up, the marker
    /// releases the holds it covers. `None` (Origin lag recovery) releases no
    /// hold. When no hold on `array` remains, the mark moves up to `through`:
    /// every op Origin held at or below it went out. A mark never moves back.
    /// Returns whether the mark was free to move.
    pub async fn complete_catchup(
        &self,
        array: &str,
        through: Hlc,
        request_id: Option<u64>,
    ) -> Result<bool, LiteError> {
        let free = self.holds()?.complete(array, request_id);
        if free {
            self.record(array, through).await?;
        }
        Ok(free)
    }

    /// Apply Origin's refusal of a catch-up of `array` with `request_id`.
    /// When `request_id` matches a started catch-up, it ends without a
    /// marker, and `array`'s mark holds.
    pub fn refuse_catchup(&self, array: &str, request_id: Option<u64>) -> Result<(), LiteError> {
        self.holds()?.refuse(array, request_id);
        Ok(())
    }

    /// Whether the mark of `array` stays put.
    fn is_held(&self, array: &str) -> Result<bool, LiteError> {
        Ok(self.holds()?.is_held(array))
    }

    fn holds(&self) -> Result<std::sync::MutexGuard<'_, CatchupHolds>, LiteError> {
        self.holds.lock().map_err(|_| LiteError::LockPoisoned)
    }

    /// Build an [`ArrayCatchupRequestMsg`] for `array` with a monotonic `request_id`.
    ///
    /// The request starts at the stored last-seen HLC. An array flagged by a
    /// `RetentionFloor` reject starts at [`Hlc::ZERO`] instead: that HLC is
    /// below Origin's GC boundary, so Origin answers with a snapshot followed
    /// by the op stream above it.
    pub fn build_request(&self, array: &str) -> ArrayCatchupRequestMsg {
        let from = if self.is_catchup_needed(array) {
            Hlc::ZERO
        } else {
            self.last_seen(array)
        };
        let request_id = self.next_request_id.fetch_add(1, Ordering::Relaxed);
        ArrayCatchupRequestMsg {
            array: array.to_owned(),
            from_hlc_bytes: from.to_bytes(),
            request_id,
        }
    }

    /// Returns `true` if a `RetentionFloor` reject flagged `array` and no
    /// snapshot has completed since.
    pub fn is_catchup_needed(&self, array: &str) -> bool {
        self.catchup_needed
            .lock()
            .ok()
            .is_some_and(|s| s.contains(array))
    }

    /// Returns `true` if `array` should request a full catch-up on connect.
    ///
    /// True when:
    /// - No `last_seen_hlc` is recorded (first connect), OR
    /// - `record_reject_retention_floor` was called (Origin GC advanced past our log).
    pub fn should_request_catchup(&self, array: &str, _current_local_hlc: Hlc) -> bool {
        if self.is_catchup_needed(array) {
            return true;
        }
        // First connect: no last-seen HLC recorded.
        let state = self.state.lock().ok();
        state.map(|s| !s.contains_key(array)).unwrap_or(false)
    }

    /// Mark `array` as needing a full catch-up on the next connect.
    ///
    /// Called when Origin sends `ArrayRejectMsg::RetentionFloor`.
    /// Persisted under `Namespace::Meta` `"array.catchup_needed:{array}"`.
    pub async fn record_reject_retention_floor(&self, array: &str) -> Result<(), LiteError> {
        let _write = self.write_lock.lock().await;
        self.catchup_needed
            .lock()
            .map_err(|_| LiteError::LockPoisoned)?
            .insert(array.to_owned());
        // Persist flag (value = 1 byte sentinel).
        self.storage
            .put(Namespace::Meta, &catchup_needed_key(array), &[1u8])
            .await
    }

    /// Clear the catchup-needed flag for `array` after a successful catch-up.
    ///
    /// Called after the snapshot stream has been fully applied.
    pub async fn clear_catchup_needed(&self, array: &str) -> Result<(), LiteError> {
        let _write = self.write_lock.lock().await;
        self.catchup_needed
            .lock()
            .map_err(|_| LiteError::LockPoisoned)?
            .remove(array);
        // Remove the persisted flag.
        self.storage
            .delete(Namespace::Meta, &catchup_needed_key(array))
            .await
    }

    /// Return all arrays that are marked as needing catch-up.
    pub fn arrays_needing_catchup(&self) -> Vec<String> {
        self.catchup_needed
            .lock()
            .ok()
            .map(|s| s.iter().cloned().collect())
            .unwrap_or_default()
    }
}

// ─── Tests ────────────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::pagedb_storage::{PagedbStorageDefault, PagedbStorageMem};
    use nodedb_array::sync::replica_id::ReplicaId;

    fn rep() -> ReplicaId {
        ReplicaId::new(1)
    }

    fn hlc(ms: u64) -> Hlc {
        Hlc::new(ms, 0, rep()).unwrap()
    }

    async fn make_tracker() -> CatchupTracker<PagedbStorageMem> {
        let storage = Arc::new(PagedbStorageMem::open_in_memory().await.unwrap());
        CatchupTracker::load(storage).await.unwrap()
    }

    #[tokio::test]
    async fn load_returns_zero_when_empty() {
        let tracker = make_tracker().await;
        assert_eq!(tracker.last_seen("any_array"), Hlc::ZERO);
    }

    #[tokio::test]
    async fn record_persists_across_load() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("catchup_test.pagedb");

        let target_hlc = hlc(42_000);

        {
            let storage = Arc::new(
                PagedbStorageDefault::open(
                    &path,
                    crate::storage::encryption::Encryption::Plaintext,
                )
                .await
                .unwrap(),
            );
            let tracker = CatchupTracker::load(Arc::clone(&storage)).await.unwrap();
            tracker.record("arr", target_hlc).await.unwrap();
            assert_eq!(tracker.last_seen("arr"), target_hlc);
        }

        {
            let storage = Arc::new(
                PagedbStorageDefault::open(
                    &path,
                    crate::storage::encryption::Encryption::Plaintext,
                )
                .await
                .unwrap(),
            );
            let tracker = CatchupTracker::load(storage).await.unwrap();
            assert_eq!(
                tracker.last_seen("arr"),
                target_hlc,
                "last_seen must survive storage restart"
            );
        }
    }

    #[tokio::test]
    async fn record_is_monotonic_only() {
        let tracker = make_tracker().await;
        let h1 = hlc(100);
        let h2 = hlc(200);

        tracker.record("x", h2).await.unwrap();
        // Recording a smaller HLC must not regress the stored value.
        tracker.record("x", h1).await.unwrap();
        assert_eq!(tracker.last_seen("x"), h2);
    }

    #[tokio::test]
    async fn build_request_carries_last_seen() {
        let tracker = make_tracker().await;
        let h = hlc(9_999);
        tracker.record("feed", h).await.unwrap();

        let req1 = tracker.build_request("feed");
        let req2 = tracker.build_request("feed");
        assert_eq!(req1.array, "feed");
        assert_eq!(req1.from_hlc_bytes, h.to_bytes());
        assert_eq!(req1.request_id, 1);
        assert_eq!(req2.request_id, 2);
    }

    #[tokio::test]
    async fn build_request_starts_at_zero_while_retention_floor_flag_is_set() {
        let tracker = make_tracker().await;
        let h = hlc(5_000);
        tracker.record("feed", h).await.unwrap();
        tracker.record_reject_retention_floor("feed").await.unwrap();

        assert!(tracker.is_catchup_needed("feed"));
        assert_eq!(
            tracker.build_request("feed").from_hlc_bytes,
            Hlc::ZERO.to_bytes(),
            "a flagged array must ask for history below the GC boundary"
        );

        tracker.clear_catchup_needed("feed").await.unwrap();
        assert!(!tracker.is_catchup_needed("feed"));
        assert_eq!(tracker.build_request("feed").from_hlc_bytes, h.to_bytes());
    }

    #[tokio::test]
    async fn a_catchup_marker_releases_the_hold_and_advances_the_mark() {
        let tracker = make_tracker().await;
        tracker.record("a", hlc(500)).await.unwrap();
        tracker.hold_mark("a").unwrap();
        tracker.record("a", hlc(700)).await.unwrap();
        assert_eq!(tracker.last_seen("a"), hlc(500), "a held mark stays put");

        tracker.catchup_sent("a", 1).unwrap();
        assert!(!tracker.complete_catchup("a", hlc(850), None).await.unwrap());
        assert!(
            tracker
                .complete_catchup("a", hlc(900), Some(1))
                .await
                .unwrap()
        );
        assert_eq!(tracker.last_seen("a"), hlc(900));
        tracker.record("a", hlc(950)).await.unwrap();
        assert_eq!(tracker.last_seen("a"), hlc(950), "the hold is released");
    }

    #[tokio::test]
    async fn a_marker_never_moves_the_mark_back() {
        let tracker = make_tracker().await;
        tracker.record("a", hlc(900)).await.unwrap();
        tracker.catchup_sent("a", 1).unwrap();
        assert!(
            tracker
                .complete_catchup("a", hlc(400), Some(1))
                .await
                .unwrap()
        );
        assert_eq!(tracker.last_seen("a"), hlc(900));
    }

    #[tokio::test]
    async fn a_frame_skipped_after_the_catchup_began_keeps_its_hold() {
        let tracker = make_tracker().await;
        tracker.record("a", hlc(500)).await.unwrap();
        tracker.catchup_sent("a", 1).unwrap();
        tracker.hold_mark("a").unwrap();

        assert!(
            !tracker
                .complete_catchup("a", hlc(900), Some(1))
                .await
                .unwrap()
        );
        assert_eq!(
            tracker.last_seen("a"),
            hlc(500),
            "the mark stays at the hold"
        );
        assert_eq!(
            tracker.build_request("a").from_hlc_bytes,
            hlc(500).to_bytes()
        );
    }

    #[tokio::test]
    async fn a_marker_releases_a_hold_on_every_array_for_its_array_only() {
        let tracker = make_tracker().await;
        tracker.record("a", hlc(100)).await.unwrap();
        tracker.record("b", hlc(100)).await.unwrap();
        tracker.hold_every_mark().unwrap();
        tracker.catchup_sent("a", 1).unwrap();
        tracker.catchup_sent("b", 2).unwrap();

        assert!(
            tracker
                .complete_catchup("a", hlc(300), Some(1))
                .await
                .unwrap()
        );
        tracker.record("b", hlc(200)).await.unwrap();
        assert_eq!(tracker.last_seen("a"), hlc(300));
        assert_eq!(tracker.last_seen("b"), hlc(100), "b awaits its own marker");
    }

    #[tokio::test]
    async fn a_refused_catchup_holds_the_mark() {
        let tracker = make_tracker().await;
        tracker.record("a", hlc(500)).await.unwrap();
        tracker.catchup_sent("a", 1).unwrap();
        tracker.refuse_catchup("a", Some(1)).unwrap();
        tracker.record("a", hlc(800)).await.unwrap();
        assert_eq!(tracker.last_seen("a"), hlc(500));
        assert!(
            !tracker
                .complete_catchup("a", hlc(900), Some(1))
                .await
                .unwrap()
        );
        assert_eq!(tracker.last_seen("a"), hlc(500));
    }

    #[tokio::test]
    async fn build_request_zero_when_unknown() {
        let tracker = make_tracker().await;
        let req = tracker.build_request("unknown");
        assert_eq!(req.from_hlc_bytes, Hlc::ZERO.to_bytes());
    }
}
