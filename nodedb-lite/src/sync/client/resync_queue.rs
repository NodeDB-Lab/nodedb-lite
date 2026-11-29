//! The shape resyncs one session asks Origin for.
//!
//! Origin answers a `ResyncRequest` with a `ShapeSnapshot` of the shape it
//! names, or with a `ShapeSnapshotReject`. Each shape holds at most one
//! resync at a time: a second gap on a shape with a resync owed or awaiting
//! its answer asks for nothing more. An answer whose body does not decode
//! names no shape. So every resync awaiting an answer is owed again, after
//! the backoff a refused shape subscribe waits.
//!
//! A reject carries a refusal class. A retryable one owes the resync again
//! after the same backoff. A permanent one releases it: the shape holds no
//! resync, so a later gap asks for a new one.

use std::collections::BTreeMap;

use nodedb_types::sync::wire::ResyncRequestMsg;

use super::shape_subscribe::backoff_ms;

/// The resyncs one session owes Origin or awaits an answer to, by shape ID.
#[derive(Debug, Default)]
pub(crate) struct ResyncQueue {
    /// Shape ID → the request and the earliest epoch-ms it goes out.
    owed: BTreeMap<String, (ResyncRequestMsg, u64)>,
    /// Shape ID → the request that went out and awaits Origin's answer.
    awaiting: BTreeMap<String, ResyncRequestMsg>,
    /// Shape ID → retries in a row since the last answer: undecodable
    /// answers and retryable refusals.
    attempts: BTreeMap<String, u32>,
}

impl ResyncQueue {
    /// Whether `shape_id` holds a resync, owed or awaiting its answer.
    pub(super) fn holds(&self, shape_id: &str) -> bool {
        self.owed.contains_key(shape_id) || self.awaiting.contains_key(shape_id)
    }

    /// Owe `request`, due now, unless its shape holds a resync. Returns
    /// whether the request is owed.
    pub(super) fn request(&mut self, request: ResyncRequestMsg) -> bool {
        if self.holds(&request.shape_id) {
            return false;
        }
        self.owed.insert(request.shape_id.clone(), (request, 0));
        true
    }

    /// Owe `request`, due now. It replaces any resync its shape holds.
    pub(super) fn owe(&mut self, request: ResyncRequestMsg) {
        self.awaiting.remove(&request.shape_id);
        self.owed.insert(request.shape_id.clone(), (request, 0));
    }

    /// Take the owed requests due at `now_ms`, in shape ID order. Each one
    /// returned awaits Origin's answer.
    pub(super) fn take_due(&mut self, now_ms: u64) -> Vec<ResyncRequestMsg> {
        let due: Vec<String> = self
            .owed
            .iter()
            .filter(|(_, (_, not_before))| *not_before <= now_ms)
            .map(|(shape_id, _)| shape_id.clone())
            .collect();
        let mut taken = Vec::with_capacity(due.len());
        for shape_id in due {
            if let Some((request, _)) = self.owed.remove(&shape_id) {
                self.awaiting.insert(shape_id, request.clone());
                taken.push(request);
            }
        }
        taken
    }

    /// Owe `requests` again, due now: they did not go out.
    pub(super) fn reowe(&mut self, requests: &[ResyncRequestMsg]) {
        for request in requests {
            self.owe(request.clone());
        }
    }

    /// Origin answered the resync of `shape_id`: the shape holds none.
    pub(super) fn answered(&mut self, shape_id: &str) {
        self.owed.remove(shape_id);
        self.awaiting.remove(shape_id);
        self.attempts.remove(shape_id);
    }

    /// Owe every resync that awaits an answer again, after its backoff
    /// counted from `now_ms`. Returns the shapes owed again, sorted.
    pub(super) fn reowe_unanswered(&mut self, now_ms: u64) -> Vec<String> {
        let awaiting = std::mem::take(&mut self.awaiting);
        let mut shapes = Vec::with_capacity(awaiting.len());
        for (shape_id, request) in awaiting {
            self.owe_after_backoff(request, now_ms);
            shapes.push(shape_id);
        }
        shapes
    }

    /// Owe the resync of `shape_id` again after its backoff counted from
    /// `now_ms`, when one awaits Origin's answer. Returns the wait in
    /// milliseconds, or `None` when no resync of the shape awaits.
    pub(super) fn retry(&mut self, shape_id: &str, now_ms: u64) -> Option<u64> {
        let request = self.awaiting.remove(shape_id)?;
        Some(self.owe_after_backoff(request, now_ms))
    }

    /// Release every resync that awaits an answer. Returns the shapes
    /// released, sorted.
    pub(super) fn release_unanswered(&mut self) -> Vec<String> {
        let awaiting = std::mem::take(&mut self.awaiting);
        let shapes: Vec<String> = awaiting.into_keys().collect();
        for shape_id in &shapes {
            self.attempts.remove(shape_id);
        }
        shapes
    }

    /// Owe `request` after its shape's backoff counted from `now_ms`.
    /// Returns the wait in milliseconds.
    fn owe_after_backoff(&mut self, request: ResyncRequestMsg, now_ms: u64) -> u64 {
        let attempts = self.attempts.entry(request.shape_id.clone()).or_insert(0);
        let wait_ms = backoff_ms(*attempts);
        *attempts = attempts.saturating_add(1);
        self.owed.insert(
            request.shape_id.clone(),
            (request, now_ms.saturating_add(wait_ms)),
        );
        wait_ms
    }

    /// Drop every resync. A reconnect starts a session that holds no shape
    /// at Origin.
    pub(super) fn clear(&mut self) {
        self.owed.clear();
        self.awaiting.clear();
        self.attempts.clear();
    }
}
