//! Per-session `CollectionSchema` announce state.
//!
//! Origin answers every announce: a `CollectionSchema` frame with the
//! collection's incarnation, or a `CollectionSchemaReject` frame. A CRDT
//! delta goes out only for a collection this session holds an answer for.

use std::collections::{HashMap, HashSet};

/// First wait before a retryable refusal is announced again.
const ANNOUNCE_RETRY_MIN_MS: u64 = 1_000;

/// Longest wait between two announces of one collection.
const ANNOUNCE_RETRY_MAX_MS: u64 = 60_000;

/// The next announce of a collection Origin answered with a retryable refusal.
#[derive(Debug, Clone, Copy)]
struct AnnounceRetry {
    /// Retryable refusals in a row.
    attempts: u32,
    /// Epoch ms before which the collection is not announced again.
    not_before_ms: u64,
}

/// What this session announced, and what Origin answered.
#[derive(Debug, Default)]
pub(crate) struct AnnounceTracker {
    /// Collections announced this session. A sent announce is not sent again.
    sent: HashSet<String>,
    /// Collections announced this session that Origin has not answered yet.
    awaiting: HashSet<String>,
    /// Collections this session holds a `CollectionSchema` answer for.
    answered: HashSet<String>,
    /// Last `descriptor_version` Lite sent per collection in this session.
    sent_version: HashMap<String, u64>,
    /// Backoff state of collections a retryable refusal answered.
    retry: HashMap<String, AnnounceRetry>,
    /// Collections whose incarnation Lite forgot. Each is announced with no
    /// pending delta, until Origin answers with the current incarnation.
    /// A new session keeps them.
    relearn: HashSet<String>,
}

impl AnnounceTracker {
    /// Whether `collection` is due an announce at `now_ms`.
    pub(crate) fn is_due(&self, collection: &str, now_ms: u64) -> bool {
        if self.sent.contains(collection) {
            return false;
        }
        self.retry
            .get(collection)
            .is_none_or(|retry| now_ms >= retry.not_before_ms)
    }

    pub(crate) fn mark_sent(&mut self, collection: &str, version: u64) {
        self.sent.insert(collection.to_string());
        self.awaiting.insert(collection.to_string());
        self.sent_version.insert(collection.to_string(), version);
    }

    /// Re-mark `collection` due if its local `current_version` exceeds the
    /// version Lite sent in this session. Compares against Lite's own
    /// `sent_version` rather than Origin's echoed version to avoid loops.
    pub(crate) fn mark_bumped(&mut self, collection: &str, current_version: u64) -> bool {
        let Some(&sent_version) = self.sent_version.get(collection) else {
            return false;
        };
        if current_version <= sent_version {
            return false;
        }
        self.sent.remove(collection);
        self.awaiting.remove(collection);
        self.retry.remove(collection);
        true
    }

    /// Collections announced this session and not answered yet, sorted.
    pub(crate) fn awaiting_names(&self) -> Vec<String> {
        let mut names: Vec<String> = self.awaiting.iter().cloned().collect();
        names.sort_unstable();
        names
    }

    /// Whether this session holds Origin's answer for `collection`.
    pub(crate) fn is_answered(&self, collection: &str) -> bool {
        self.answered.contains(collection)
    }

    /// Record a `CollectionSchema` answer. A later announce is not needed.
    pub(crate) fn record_answer(&mut self, collection: &str) {
        self.sent.insert(collection.to_string());
        self.answered.insert(collection.to_string());
        self.awaiting.remove(collection);
        self.retry.remove(collection);
        self.relearn.remove(collection);
    }

    /// Collections announced to learn a forgotten incarnation, sorted.
    pub(crate) fn relearn_names(&self) -> Vec<String> {
        let mut names: Vec<String> = self.relearn.iter().cloned().collect();
        names.sort_unstable();
        names
    }

    /// Record a retryable refusal: announce again after a capped backoff.
    /// Returns the wait in ms.
    pub(crate) fn record_retryable(&mut self, collection: &str, now_ms: u64) -> u64 {
        self.sent.remove(collection);
        self.answered.remove(collection);
        self.awaiting.remove(collection);
        self.sent_version.remove(collection);
        let attempts = self
            .retry
            .get(collection)
            .map_or(1, |retry| retry.attempts.saturating_add(1));
        let wait_ms = retry_wait_ms(attempts);
        self.retry.insert(
            collection.to_string(),
            AnnounceRetry {
                attempts,
                not_before_ms: now_ms.saturating_add(wait_ms),
            },
        );
        wait_ms
    }

    /// Record a permanent refusal: no announce of `collection` this session.
    pub(crate) fn record_permanent(&mut self, collection: &str) {
        self.sent.insert(collection.to_string());
        self.answered.remove(collection);
        self.awaiting.remove(collection);
        self.retry.remove(collection);
    }

    /// Forget the answer for `collection`, so the next tick announces it
    /// again and learns its current incarnation. The announce goes out even
    /// when the collection has no pending delta.
    pub(crate) fn forget(&mut self, collection: &str) {
        self.sent.remove(collection);
        self.answered.remove(collection);
        self.awaiting.remove(collection);
        self.retry.remove(collection);
        self.sent_version.remove(collection);
        self.relearn.insert(collection.to_string());
    }

    /// Start a new session: every collection is announced again. A
    /// collection still to relearn stays so.
    pub(crate) fn reset(&mut self) {
        self.sent.clear();
        self.answered.clear();
        self.awaiting.clear();
        self.retry.clear();
        self.sent_version.clear();
    }
}

/// The wait before retry `attempts`: doubling from the minimum, capped.
fn retry_wait_ms(attempts: u32) -> u64 {
    let shift = attempts.saturating_sub(1).min(16);
    ANNOUNCE_RETRY_MIN_MS
        .saturating_mul(1u64 << shift)
        .min(ANNOUNCE_RETRY_MAX_MS)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_answer_ends_the_announce() {
        let mut tracker = AnnounceTracker::default();
        assert!(tracker.is_due("orders", 0));
        tracker.mark_sent("orders", 1);
        assert!(!tracker.is_due("orders", 0));
        assert!(!tracker.is_answered("orders"));
        tracker.record_answer("orders");
        assert!(tracker.is_answered("orders"));
        assert!(!tracker.is_due("orders", u64::MAX));
    }

    #[test]
    fn a_retryable_refusal_backs_off_with_a_cap() {
        let mut tracker = AnnounceTracker::default();
        tracker.mark_sent("orders", 1);
        assert_eq!(tracker.record_retryable("orders", 10_000), 1_000);
        assert!(!tracker.is_due("orders", 10_999));
        assert!(tracker.is_due("orders", 11_000));
        tracker.mark_sent("orders", 1);
        assert_eq!(tracker.record_retryable("orders", 0), 2_000);
        for _ in 0..20 {
            tracker.record_retryable("orders", 0);
        }
        assert_eq!(tracker.record_retryable("orders", 0), ANNOUNCE_RETRY_MAX_MS);
        tracker.record_answer("orders");
        tracker.forget("orders");
        assert_eq!(tracker.record_retryable("orders", 0), 1_000);
    }

    #[test]
    fn a_forgotten_collection_is_relearned_until_answered() {
        let mut tracker = AnnounceTracker::default();
        tracker.record_answer("orders");
        tracker.forget("orders");
        assert_eq!(tracker.relearn_names(), vec!["orders".to_string()]);
        assert!(tracker.is_due("orders", 0));
        tracker.mark_sent("orders", 1);
        tracker.reset();
        assert_eq!(tracker.relearn_names(), vec!["orders".to_string()]);
        tracker.record_answer("orders");
        assert!(tracker.relearn_names().is_empty());
    }

    #[test]
    fn only_an_unanswered_announce_awaits_an_answer() {
        let mut tracker = AnnounceTracker::default();
        for name in ["answered", "pending", "refused", "retried"] {
            tracker.mark_sent(name, 1);
        }
        tracker.record_answer("answered");
        tracker.record_permanent("refused");
        tracker.record_retryable("retried", 0);
        assert_eq!(tracker.awaiting_names(), vec!["pending".to_string()]);
        tracker.reset();
        assert!(tracker.awaiting_names().is_empty());
    }

    #[test]
    fn a_permanent_refusal_holds_until_the_next_session() {
        let mut tracker = AnnounceTracker::default();
        tracker.mark_sent("orders", 1);
        tracker.record_permanent("orders");
        assert!(!tracker.is_due("orders", u64::MAX));
        tracker.reset();
        assert!(tracker.is_due("orders", 0));
    }

    #[test]
    fn mark_bumped_reannounces_and_prevents_echo_loops() {
        let mut tracker = AnnounceTracker::default();
        assert!(!tracker.mark_bumped("unseen", 2));

        tracker.mark_sent("orders", 2);
        tracker.record_answer("orders");
        // Lower or equal version (e.g. Origin echoing version 1) does not loop.
        assert!(!tracker.mark_bumped("orders", 1));
        assert!(!tracker.mark_bumped("orders", 2));
        assert!(!tracker.is_due("orders", 0));

        // Local bump above Lite's sent_version (2 -> 3) marks due again.
        assert!(tracker.mark_bumped("orders", 3));
        assert!(tracker.is_due("orders", 0));
        tracker.mark_sent("orders", 3);
        assert!(!tracker.is_due("orders", 0));

        // Retryable refusal and session reset both clear sent_version.
        tracker.record_retryable("orders", 1_000);
        assert!(!tracker.mark_bumped("orders", 4));
        assert!(!tracker.is_due("orders", 1_000));

        tracker.mark_sent("orders", 4);
        tracker.reset();
        assert!(!tracker.mark_bumped("orders", 5));
        assert!(tracker.is_due("orders", 0));
    }
}
