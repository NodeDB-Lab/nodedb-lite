//! `SyncArrayCatchUpDelegate` — where each array catch-up begins and ends.
//!
//! A supertrait of [`SyncDelegate`](super::SyncDelegate), so the transport
//! reaches it through the same `Arc<dyn SyncDelegate>`.

use nodedb_types::sync::wire::{ArrayAdvisoryRefusedMsg, ArrayCatchupCompleteMsg};

/// The begin and end of each array catch-up.
///
/// A catch-up begins when its `ArrayCatchupRequest` goes out. Origin ends it
/// with `ArrayCatchupComplete` after its last frame, or refuses it with
/// `ArrayAdvisoryRefused`. A catch-up Origin starts on its own, after the
/// session's array channel refused frames, ends with `ArrayCatchupComplete`
/// too.
///
/// Called from inside a Tokio runtime, under the same contract as
/// [`SyncDelegate`](super::SyncDelegate).
#[async_trait::async_trait]
pub trait SyncArrayCatchUpDelegate: Send + Sync + 'static {
    /// The catch-up request for `array` with `request_id` is about to go out.
    /// The push loop calls it right before the send, so Origin's answer never
    /// arrives first.
    fn array_catchup_sent(&self, array: &str, request_id: u64);

    /// Apply an `ArrayCatchupComplete`.
    ///
    /// When `request_id` is `Some(id)`, the marker releases the holds covered
    /// by that request: each one set before it began. `None` (Origin lag
    /// recovery) releases no hold. When no hold on the array remains, the
    /// array's catch-up mark moves up to the HLC Origin streamed through. A
    /// hold set by a frame skipped after the catch-up began stays, and the
    /// mark stays with it. Errors are logged.
    async fn handle_array_catchup_complete(&self, msg: &ArrayCatchupCompleteMsg);

    /// Apply Origin's refusal of an `ArrayCatchupRequest`. When `request_id`
    /// matches a started catch-up, that request ends with no marker and the
    /// array's mark holds. `None` ends no started catch-up. A refusal that
    /// names no array holds every mark. Errors are logged.
    fn handle_array_catchup_refused(&self, msg: &ArrayAdvisoryRefusedMsg);
}
