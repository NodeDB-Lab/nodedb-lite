//! Session catch-up — the requests a new sync session sends to resume every
//! array this replica holds, the catch-up an undecodable array frame forces,
//! and the tracker access the apply paths use to record what they applied.
//!
//! A held mark is released only by the `ArrayCatchupComplete` that ends a
//! catch-up which began after the hold.

use std::sync::Arc;

use nodedb_types::sync::wire::array::ArrayCatchupRequestMsg;

use crate::error::LiteError;
use crate::storage::engine::StorageEngine;
use crate::sync::array::catchup::CatchupTracker;

use super::dispatcher::ArrayInbound;

impl<S: StorageEngine> ArrayInbound<S> {
    /// The per-array high-water mark of ops applied from Origin.
    pub fn catchup_tracker(&self) -> &Arc<CatchupTracker<S>> {
        &self.catchup
    }

    /// Start the catch-up round for a new session.
    ///
    /// Drops partial snapshot assemblies left by the previous session, then
    /// returns one [`ArrayCatchupRequestMsg`] per array in the local schema
    /// registry, sorted by name. Each request starts at the tracker's
    /// last-seen HLC, or at [`nodedb_array::sync::hlc::Hlc::ZERO`] for an
    /// array a `RetentionFloor` reject flagged. A mark the previous session
    /// held stays held: the end marker of its catch-up in this session
    /// releases it. Returns an empty list when the replica holds no arrays.
    pub fn begin_catchup_round(&self) -> Result<Vec<ArrayCatchupRequestMsg>, LiteError> {
        self.discard_partial_snapshots()?;
        self.catchup.begin_session()?;
        Ok(self.catchup_requests())
    }

    /// Hold every array's high-water mark, and return a catch-up request
    /// per array from its mark, sorted by name.
    ///
    /// An array frame from Origin whose body does not decode names no
    /// array. Its op stays missing until Origin sends it again. The held
    /// marks keep every later op from moving a mark past it. Each array's
    /// catch-up asks for it again, and its end marker releases the array.
    pub fn hold_catchup(&self) -> Result<Vec<ArrayCatchupRequestMsg>, LiteError> {
        self.catchup.hold_every_mark()?;
        Ok(self.catchup_requests())
    }

    /// One catch-up request per array in the local schema registry, sorted
    /// by name.
    fn catchup_requests(&self) -> Vec<ArrayCatchupRequestMsg> {
        let mut arrays = self.schemas.list_arrays();
        arrays.sort_unstable();
        arrays
            .iter()
            .map(|array| self.catchup.build_request(array))
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use nodedb_array::sync::hlc::Hlc;

    use super::super::fixtures::{hlc, make_inbound, simple_schema};

    #[tokio::test(flavor = "multi_thread")]
    async fn catchup_round_is_empty_without_arrays() {
        let (inbound, _schemas, _pending, _storage) = make_inbound().await;
        assert!(inbound.begin_catchup_round().unwrap().is_empty());
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn catchup_round_requests_each_array_from_its_last_seen_hlc() {
        let (inbound, schemas, _pending, _storage) = make_inbound().await;
        schemas.put_schema("b", &simple_schema("b")).await.unwrap();
        schemas.put_schema("a", &simple_schema("a")).await.unwrap();
        inbound
            .catchup_tracker()
            .record("b", hlc(700))
            .await
            .unwrap();

        let requests = inbound.begin_catchup_round().unwrap();
        assert_eq!(requests.len(), 2);
        assert_eq!(requests[0].array, "a");
        assert_eq!(requests[0].from_hlc_bytes, Hlc::ZERO.to_bytes());
        assert_eq!(requests[1].array, "b");
        assert_eq!(requests[1].from_hlc_bytes, hlc(700).to_bytes());
        assert!(requests[0].request_id < requests[1].request_id);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_skipped_op_holds_the_mark_until_a_later_catchup_completes() {
        let (inbound, schemas, _pending, _storage) = make_inbound().await;
        schemas.put_schema("a", &simple_schema("a")).await.unwrap();
        let tracker = inbound.catchup_tracker();
        tracker.record("a", hlc(500)).await.unwrap();

        // An undecodable frame names no array: every mark holds, and this
        // session asks again from each mark.
        let held = inbound.hold_catchup().unwrap();
        assert_eq!(held.len(), 1);
        assert_eq!(held[0].from_hlc_bytes, hlc(500).to_bytes());

        // A later applied op does not move the mark past the skipped one,
        // and a new session keeps the hold.
        tracker.record("a", hlc(900)).await.unwrap();
        let requests = inbound.begin_catchup_round().unwrap();
        assert_eq!(requests[0].from_hlc_bytes, hlc(500).to_bytes());
        tracker.record("a", hlc(900)).await.unwrap();
        assert_eq!(tracker.last_seen("a"), hlc(500));

        // The end marker of the round's catch-up releases the hold.
        let req_id = requests[0].request_id;
        tracker.catchup_sent("a", req_id).unwrap();
        assert!(
            tracker
                .complete_catchup("a", hlc(900), Some(req_id))
                .await
                .unwrap()
        );
        assert_eq!(tracker.last_seen("a"), hlc(900));

        // An op that did not apply holds the mark of its own array again.
        tracker.hold_mark("a").unwrap();
        tracker.record("a", hlc(1_200)).await.unwrap();
        let requests = inbound.begin_catchup_round().unwrap();
        assert_eq!(requests[0].from_hlc_bytes, hlc(900).to_bytes());
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn catchup_round_requests_flagged_array_from_zero() {
        let (inbound, schemas, _pending, _storage) = make_inbound().await;
        schemas.put_schema("a", &simple_schema("a")).await.unwrap();
        let tracker = inbound.catchup_tracker();
        tracker.record("a", hlc(900)).await.unwrap();
        tracker.record_reject_retention_floor("a").await.unwrap();

        let requests = inbound.begin_catchup_round().unwrap();
        assert_eq!(requests.len(), 1);
        assert_eq!(requests[0].from_hlc_bytes, Hlc::ZERO.to_bytes());
    }
}
