// SPDX-License-Identifier: Apache-2.0

//! `SyncArrayCatchUpDelegate` for `NodeDbLite`: the begin and end of each
//! array catch-up, applied to the array's catch-up mark.

use nodedb_array::sync::hlc::Hlc;
use nodedb_types::sync::wire::{ArrayAdvisoryRefusedMsg, ArrayCatchupCompleteMsg};

use crate::nodedb::core::NodeDbLite;
use crate::storage::engine::StorageEngine;

#[async_trait::async_trait]
impl<S: StorageEngine> crate::sync::SyncArrayCatchUpDelegate for NodeDbLite<S> {
    fn array_catchup_sent(&self, array: &str) {
        if let Err(error) = self.array_inbound.catchup_tracker().catchup_sent(array) {
            tracing::warn!(
                array,
                %error,
                "SyncDelegate: array catch-up start not recorded; its end marker releases no hold"
            );
        }
    }

    async fn handle_array_catchup_complete(&self, msg: &ArrayCatchupCompleteMsg) {
        // A read-only database applies no op of the catch-up, so its mark
        // does not move.
        if super::array::refuses_inbound(self, "handle_array_catchup_complete") {
            return;
        }
        let through = Hlc::from_bytes(&msg.through_hlc_bytes);
        match self
            .array_inbound
            .catchup_tracker()
            .complete_catchup(&msg.array, through)
            .await
        {
            Ok(true) => tracing::debug!(
                array = %msg.array,
                through = ?through,
                "array catch-up complete; the mark moved up to its end"
            ),
            Ok(false) => tracing::debug!(
                array = %msg.array,
                through = ?through,
                "array catch-up complete; a skipped op still holds the mark"
            ),
            Err(error) => tracing::warn!(
                array = %msg.array,
                %error,
                "SyncDelegate: array catch-up end marker not applied; the mark stays put"
            ),
        }
    }

    fn handle_array_catchup_refused(&self, msg: &ArrayAdvisoryRefusedMsg) {
        let tracker = self.array_inbound.catchup_tracker();
        let held = if msg.array.is_empty() {
            tracker.hold_every_mark()
        } else {
            tracker.refuse_catchup(&msg.array)
        };
        if let Err(error) = held {
            tracing::warn!(
                array = %msg.array,
                %error,
                "SyncDelegate: failed to hold the array catch-up mark after a refused catch-up"
            );
        }
    }
}
