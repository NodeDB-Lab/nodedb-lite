// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;
use std::time::Duration;

use super::super::limits::SnapshotLimits;
use super::SnapshotCore;
use crate::error::LiteError;
use crate::storage::publish_hook::CommitId;

fn core(at: i64) -> Arc<SnapshotCore> {
    Arc::new(SnapshotCore::starting_at(at))
}

#[test]
fn capture_reads_the_published_high_water() {
    let core = core(7);
    let first = core.capture(CommitId::new(1));
    assert_eq!(first.cut.ordinal, 7);
    assert_eq!(first.cut.source_seq, 0);
    assert_eq!(first.cut.commit, CommitId::new(1));
    core.publish_ordinal(12);
    core.bump_source_seq();
    assert_eq!(core.source_seq(), 1);
    let second = core.capture(CommitId::new(2));
    assert_eq!(second.cut.ordinal, 12);
    assert_eq!(second.cut.source_seq, 1);
    assert!(second.cut.captured_at_ms > 0);
}

#[test]
fn horizon_is_the_high_water_without_pins() {
    let core = core(7);
    assert_eq!(core.horizon(), 7);
    core.publish_ordinal(30);
    assert_eq!(core.horizon(), 30);
    assert_eq!(core.open_pins(), 0);
}

#[test]
fn a_lease_holds_the_horizon_until_dropped() {
    let core = core(7);
    let pinned = core.capture(CommitId::new(1));
    core.publish_ordinal(30);
    assert_eq!(core.horizon(), 7, "the open pin holds the horizon");
    let later = core.capture(CommitId::new(2));
    assert_eq!(core.horizon(), 7);
    drop(pinned);
    assert_eq!(core.horizon(), 30);
    drop(later);
    assert_eq!(core.horizon(), 30);
    assert_eq!(core.open_pins(), 0);
}

#[test]
fn equal_ordinal_pins_count_separately() {
    let core = core(7);
    let first = core.capture(CommitId::new(1));
    let second = core.capture(CommitId::new(1));
    core.publish_ordinal(30);
    assert_eq!(core.open_pins(), 2);
    drop(first);
    assert_eq!(core.open_pins(), 1);
    assert_eq!(
        core.horizon(),
        7,
        "the second pin at the same ordinal still holds it"
    );
    drop(second);
    assert_eq!(core.horizon(), 30);
}

#[test]
fn max_open_marks_oldest_active_pin_expiring_and_preserves_horizon_until_drop() {
    let core = Arc::new(SnapshotCore::with_limits(
        10,
        SnapshotLimits {
            max_open: 2,
            ..SnapshotLimits::default()
        },
    ));
    let oldest = core.capture(CommitId::new(1));
    core.publish_ordinal(20);
    let second = core.capture(CommitId::new(2));
    core.publish_ordinal(30);

    assert!(oldest.lease.check_active(oldest.cut.captured_at_ms).is_ok());
    assert!(second.lease.check_active(second.cut.captured_at_ms).is_ok());

    // Capturing a 3rd pin marks `oldest` expiring, leaving 2 active (`second`, `third`).
    let third = core.capture(CommitId::new(3));
    assert!(matches!(
        oldest.lease.check_active(oldest.cut.captured_at_ms),
        Err(LiteError::SnapshotExpired { .. })
    ));
    assert!(second.lease.check_active(second.cut.captured_at_ms).is_ok());
    assert!(third.lease.check_active(third.cut.captured_at_ms).is_ok());
    assert_eq!(core.open_pins(), 3);
    assert_eq!(
        core.horizon(),
        10,
        "un-dropped expiring pin still holds its ordinal"
    );

    drop(oldest);
    assert_eq!(core.open_pins(), 2);
    assert_eq!(core.horizon(), 20);
    drop(second);
    assert_eq!(core.horizon(), 30);
    drop(third);
    assert_eq!(core.open_pins(), 0);
}

#[test]
fn max_age_expires_open_pin_on_check_and_subsequent_capture() {
    let core = Arc::new(SnapshotCore::with_limits(
        5,
        SnapshotLimits {
            max_age_ms: 5,
            ..SnapshotLimits::default()
        },
    ));
    let aged = core.capture(CommitId::new(1));
    std::thread::sleep(Duration::from_millis(12));

    // A later capture sees the aged pin exceed `max_age_ms` and marks it expiring
    // before counting active pins.
    let fresh = core.capture(CommitId::new(2));
    assert!(matches!(
        aged.lease.check_active(aged.cut.captured_at_ms),
        Err(LiteError::SnapshotExpired { .. })
    ));
    assert!(fresh.lease.check_active(fresh.cut.captured_at_ms).is_ok());

    // Waiting past `max_age_ms` also expires `fresh` via `check_active` directly.
    std::thread::sleep(Duration::from_millis(12));
    assert!(matches!(
        fresh.lease.check_active(fresh.cut.captured_at_ms),
        Err(LiteError::SnapshotExpired { .. })
    ));
}

#[test]
fn structural_epoch_bump_invalidates_only_changed_collection() {
    let core = core(1);
    core.bump_structural("orders");
    let capture = core.capture(CommitId::new(1));
    let captured_orders = capture.structural_seq.get("orders").copied().unwrap_or(0);
    let captured_users = capture.structural_seq.get("users").copied().unwrap_or(0);
    assert_eq!(captured_orders, 1);
    assert_eq!(captured_users, 0);

    assert!(
        core.check_collection_epoch("orders", captured_orders)
            .is_ok()
    );
    assert!(core.check_collection_epoch("users", captured_users).is_ok());

    core.bump_structural("orders");
    assert!(matches!(
        core.check_collection_epoch("orders", captured_orders),
        Err(LiteError::SnapshotInvalidated { ref collection }) if collection == "orders"
    ));
    assert!(core.check_collection_epoch("users", captured_users).is_ok());
}

#[test]
fn capture_freezes_kv_overlay_via_cow() {
    use std::num::NonZeroUsize;

    use crate::nodedb::{KvLocalState, LockExt};

    let core = core(1);
    let empty = core.capture(CommitId::new(1));
    assert!(empty.kv_overlay.is_empty());

    let kv_local = Arc::new(KvLocalState::new(NonZeroUsize::new(8).expect("cap")));
    core.set_kv_local(&kv_local);
    {
        let mut buf = kv_local.write_buf.lock_or_recover();
        Arc::make_mut(&mut buf.overlay).insert(b"col\0k1".to_vec(), Some(b"v1".to_vec()));
    }

    let captured = core.capture(CommitId::new(2));
    assert_eq!(
        captured.kv_overlay.get(b"col\0k1".as_slice()),
        Some(&Some(b"v1".to_vec()))
    );

    // Later CoW mutation must not mutate the captured overlay.
    {
        let mut buf = kv_local.write_buf.lock_or_recover();
        let overlay = Arc::make_mut(&mut buf.overlay);
        overlay.insert(b"col\0k1".to_vec(), None);
        overlay.insert(b"col\0k2".to_vec(), Some(b"v2".to_vec()));
    }
    assert_eq!(
        captured.kv_overlay.get(b"col\0k1".as_slice()),
        Some(&Some(b"v1".to_vec()))
    );
    assert!(!captured.kv_overlay.contains_key(b"col\0k2".as_slice()));
}

#[test]
fn enforce_retained_bytes_expires_oldest_non_expiring_pin_first() {
    let core = core(1);
    core.set_limits(SnapshotLimits {
        max_retained_bytes: 4096,
        ..SnapshotLimits::default()
    });

    let first = core.capture(CommitId::new(1));
    let second = core.capture(CommitId::new(2));

    assert_eq!(core.enforce_retained_bytes(4096), 0);
    assert!(first.lease.check_active(first.cut.captured_at_ms).is_ok());
    assert!(second.lease.check_active(second.cut.captured_at_ms).is_ok());

    assert_eq!(core.enforce_retained_bytes(4097), 1);
    assert!(matches!(
        first.lease.check_active(first.cut.captured_at_ms),
        Err(LiteError::SnapshotExpired { .. })
    ));
    assert!(second.lease.check_active(second.cut.captured_at_ms).is_ok());

    assert_eq!(core.enforce_retained_bytes(4097), 1);
    assert!(matches!(
        second.lease.check_active(second.cut.captured_at_ms),
        Err(LiteError::SnapshotExpired { .. })
    ));
    assert_eq!(core.enforce_retained_bytes(4097), 0);
}

#[test]
fn record_compaction_outcome_expires_open_pins_after_consecutive_starvation() {
    let core = core(1);
    core.set_limits(SnapshotLimits {
        compaction_starvation: 3,
        ..SnapshotLimits::default()
    });

    // Declined compactions without any registered SnapshotCore pins reset the streak.
    assert!(!core.record_compaction_outcome(true));

    let first = core.capture(CommitId::new(1));
    let second = core.capture(CommitId::new(2));

    // Streak builds, resets on a successful compaction, then trips at threshold 3.
    assert!(!core.record_compaction_outcome(true));
    assert!(!core.record_compaction_outcome(true));
    assert!(!core.record_compaction_outcome(false));
    assert!(first.lease.check_active(first.cut.captured_at_ms).is_ok());

    assert!(!core.record_compaction_outcome(true));
    assert!(!core.record_compaction_outcome(true));
    assert!(core.record_compaction_outcome(true));
    assert!(matches!(
        first.lease.check_active(first.cut.captured_at_ms),
        Err(LiteError::SnapshotExpired { .. })
    ));
    assert!(matches!(
        second.lease.check_active(second.cut.captured_at_ms),
        Err(LiteError::SnapshotExpired { .. })
    ));

    // Zero compaction_starvation disables streak-based expiry.
    drop((first, second));
    core.set_limits(SnapshotLimits {
        compaction_starvation: 0,
        ..SnapshotLimits::default()
    });
    let third = core.capture(CommitId::new(3));
    for _ in 0..5 {
        assert!(!core.record_compaction_outcome(true));
    }
    assert!(third.lease.check_active(third.cut.captured_at_ms).is_ok());
}
