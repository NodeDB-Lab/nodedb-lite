//! Which arrays' catch-up marks stay put, and which catch-up releases each.
//!
//! An op from Origin the array did not apply holds the array's mark. A frame
//! that names no array holds every mark. A held mark does not move, so no
//! later op moves it past the skipped one.
//!
//! A catch-up begins when its `ArrayCatchupRequest` goes out with a client
//! `request_id`. Origin ends it with `ArrayCatchupComplete` carrying
//! `request_id: Some(id)`. Every op Origin held went out in it, so it
//! re-sent each op skipped before it began. Its end marker releases the
//! holds set before that `id` began. A hold set after it began stays: that
//! skip can fall after Origin read its op log.
//!
//! An `ArrayCatchupComplete` with `request_id: None` comes from a catch-up
//! Origin started on its own (lag recovery). It releases no hold.
//!
//! Each event takes the next number from one counter, so a hold and a
//! catch-up start compare by number. A catch-up refused with
//! `ArrayAdvisoryRefused` ends the matching `request_id` (if `Some(id)`)
//! without the marker and holds its array. An `ArrayAdvisoryRefused` with
//! `request_id: None` ends no started client catch-up.

use std::collections::{HashMap, HashSet};

/// A client-initiated catch-up request awaiting completion or refusal.
#[derive(Debug)]
struct StartedCatchup {
    array: String,
    event: u64,
}

/// The holds and the started catch-ups of one replica.
#[derive(Debug, Default)]
pub(crate) struct CatchupHolds {
    /// The number the next event takes.
    next_event: u64,
    /// Array → the number of its latest hold.
    held: HashMap<String, u64>,
    /// The number of the latest hold on every array, while one stands.
    every: Option<u64>,
    /// Arrays a catch-up released from the hold on every array.
    released_from_every: HashSet<String>,
    /// `request_id` → the catch-up that went out and has no end yet.
    started: HashMap<u64, StartedCatchup>,
}

impl CatchupHolds {
    /// Take the next event number.
    fn tick(&mut self) -> u64 {
        let event = self.next_event;
        self.next_event = self.next_event.saturating_add(1);
        event
    }

    /// Hold the mark of `array`: an op from Origin for it did not apply.
    pub(crate) fn hold(&mut self, array: &str) {
        let event = self.tick();
        self.held.insert(array.to_owned(), event);
    }

    /// Hold every array's mark: a frame from Origin named no array.
    pub(crate) fn hold_every(&mut self) {
        let event = self.tick();
        self.every = Some(event);
        self.released_from_every.clear();
    }

    /// Whether the mark of `array` stays put.
    pub(crate) fn is_held(&self, array: &str) -> bool {
        self.held.contains_key(array)
            || (self.every.is_some() && !self.released_from_every.contains(array))
    }

    /// A catch-up request for `array` goes out with `request_id`.
    pub(crate) fn begin(&mut self, array: &str, request_id: u64) {
        let event = self.tick();
        self.started.insert(
            request_id,
            StartedCatchup {
                array: array.to_owned(),
                event,
            },
        );
    }

    /// Apply the `ArrayCatchupComplete` of `array` with `request_id`.
    ///
    /// When `request_id` is `Some(id)` and matches an active started catch-up
    /// of `array`, it ends that catch-up and releases every hold on `array`
    /// set before it began. When `request_id` is `Some(id)` for an unknown
    /// or mismatched catch-up, no hold is released and `false` is returned.
    ///
    /// When `request_id` is `None`, the marker comes from a catch-up Origin
    /// started on its own (lag recovery). It ends no started catch-up and
    /// releases no hold. Returns whether the mark of `array` is free to move.
    pub(crate) fn complete(&mut self, array: &str, request_id: Option<u64>) -> bool {
        let Some(id) = request_id else {
            return !self.is_held(array);
        };
        let Some(started_event) = self
            .started
            .get(&id)
            .filter(|started| started.array == array)
            .map(|started| started.event)
        else {
            return false;
        };
        self.started.remove(&id);
        if self
            .held
            .get(array)
            .is_some_and(|hold| *hold < started_event)
        {
            self.held.remove(array);
        }
        if self.every.is_some_and(|hold| hold < started_event) {
            self.released_from_every.insert(array.to_owned());
        }
        !self.is_held(array)
    }

    /// Apply the refusal of a catch-up of `array` with `request_id`.
    ///
    /// When `request_id` is `Some(id)`, ends only the started catch-up
    /// matching `id` (if its array matches, or if `array` is empty) and
    /// holds the mark; an unknown or mismatched `Some(id)` leaves active
    /// catch-ups and holds untouched.
    ///
    /// When `request_id` is `None`, ends no started catch-up and holds
    /// `array` (or every array when `array` is empty).
    pub(crate) fn refuse(&mut self, array: &str, request_id: Option<u64>) {
        if let Some(id) = request_id {
            let matches = self
                .started
                .get(&id)
                .is_some_and(|started| array.is_empty() || started.array == array);
            if matches {
                self.started.remove(&id);
            } else if !array.is_empty() {
                return;
            }
        }
        if array.is_empty() {
            self.hold_every();
        } else {
            self.hold(array);
        }
    }

    /// Start a new session. No catch-up of the last session gets an end
    /// marker. Every hold stays until a catch-up of this session releases
    /// it.
    pub(crate) fn begin_session(&mut self) {
        self.started.clear();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_marker_releases_a_hold_set_before_its_catchup_began() {
        let mut holds = CatchupHolds::default();
        holds.hold("a");
        holds.begin("a", 1);
        assert!(holds.is_held("a"));
        assert!(holds.complete("a", Some(1)));
        assert!(!holds.is_held("a"));
    }

    #[test]
    fn a_hold_set_after_the_catchup_began_stays() {
        let mut holds = CatchupHolds::default();
        holds.hold("a");
        holds.begin("a", 1);
        holds.hold("a");
        assert!(!holds.complete("a", Some(1)));
        assert!(holds.is_held("a"));
    }

    #[test]
    fn a_marker_with_no_started_catchup_releases_nothing() {
        let mut holds = CatchupHolds::default();
        holds.hold("a");
        holds.begin("a", 1);
        assert!(
            !holds.complete("a", None),
            "Origin lag recovery (None) releases no held mark"
        );
        assert!(holds.is_held("a"));
        assert!(holds.started.contains_key(&1));
        assert!(
            holds.complete("b", None),
            "an array with no hold is free to move on lag recovery"
        );
        assert!(
            holds.complete("a", Some(1)),
            "client catch-up still completes after lag recovery"
        );
    }

    #[test]
    fn complete_pairs_by_request_id_out_of_order() {
        let mut holds = CatchupHolds::default();
        holds.begin("a", 1);
        holds.hold("a");
        holds.begin("a", 2);

        // Request 2 completes first: releases the hold set before 2, leaving 1 in flight.
        assert!(holds.complete("a", Some(2)));
        assert!(!holds.is_held("a"));
        assert!(holds.started.contains_key(&1));

        // A new hold set after 2 is not released when late request 1 completes.
        holds.hold("a");
        assert!(!holds.complete("a", Some(1)));
        assert!(holds.is_held("a"));

        // Completing in chronological order also leaves the newer request intact.
        let mut holds2 = CatchupHolds::default();
        holds2.begin("a", 10);
        holds2.hold("a");
        holds2.begin("a", 11);
        assert!(!holds2.complete("a", Some(10)));
        assert!(holds2.complete("a", Some(11)));
    }

    #[test]
    fn complete_ignores_unknown_and_mismatched_request_ids() {
        let mut holds = CatchupHolds::default();
        holds.hold("a");
        holds.begin("a", 1);
        holds.begin("b", 2);

        assert!(!holds.complete("a", Some(999)));
        assert!(!holds.complete("a", Some(2)));
        assert!(!holds.complete("c", Some(999)));
        assert!(holds.is_held("a"));
        assert!(holds.started.contains_key(&1));
        assert!(holds.started.contains_key(&2));

        assert!(holds.complete("b", Some(2)));
        assert!(holds.complete("a", Some(1)));
    }

    #[test]
    fn a_hold_on_every_array_is_released_array_by_array() {
        let mut holds = CatchupHolds::default();
        holds.hold_every();
        holds.begin("a", 1);
        holds.begin("b", 2);
        assert!(holds.complete("a", Some(1)));
        assert!(holds.is_held("b"));
        assert!(holds.is_held("never_requested"));
        assert!(holds.complete("b", Some(2)));

        holds.hold_every();
        assert!(holds.is_held("a"), "a new hold on every array holds again");
    }

    #[test]
    fn a_refused_catchup_holds_its_array() {
        let mut holds = CatchupHolds::default();
        holds.begin("a", 1);
        holds.refuse("a", Some(1));
        assert!(holds.is_held("a"));
        assert!(!holds.started.contains_key(&1));
        assert!(
            !holds.complete("a", Some(1)),
            "the refusal ended the catch-up, so a later marker starts none"
        );
    }

    #[test]
    fn refuse_pairs_by_request_id_and_leaves_unrelated_holds_intact() {
        let mut holds = CatchupHolds::default();
        holds.hold("a");
        holds.begin("a", 1);
        holds.begin("b", 2);

        // Unknown or mismatched request_id does not touch active requests or holds.
        holds.refuse("a", Some(999));
        holds.refuse("a", Some(2));
        assert!(holds.started.contains_key(&1));
        assert!(holds.started.contains_key(&2));
        assert!(holds.complete("b", Some(2)));

        // A refusal with request_id: None ends no started client catch-up.
        holds.refuse("a", None);
        assert!(holds.started.contains_key(&1));
        assert!(holds.is_held("a"));

        // Refusing exact request_id 1 removes only 1.
        holds.refuse("a", Some(1));
        assert!(!holds.started.contains_key(&1));
    }

    #[test]
    fn a_new_session_drops_the_started_catchups_and_keeps_the_holds() {
        let mut holds = CatchupHolds::default();
        holds.hold("a");
        holds.begin("a", 1);
        holds.begin_session();
        assert!(holds.is_held("a"));
        assert!(!holds.complete("a", Some(1)));
        holds.begin("a", 2);
        assert!(holds.complete("a", Some(2)));
    }
}
