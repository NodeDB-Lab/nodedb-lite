// SPDX-License-Identifier: Apache-2.0

//! `SyncArrayCatchUpDelegate` for `NodeDbLite`: the begin and end of each
//! array catch-up, applied to the array's catch-up mark.

use nodedb_array::sync::hlc::Hlc;
use nodedb_types::sync::wire::{ArrayAdvisoryRefusedMsg, ArrayCatchupCompleteMsg};

use crate::nodedb::core::NodeDbLite;
use crate::storage::engine::StorageEngine;

#[async_trait::async_trait]
impl<S: StorageEngine> crate::sync::SyncArrayCatchUpDelegate for NodeDbLite<S> {
    fn array_catchup_sent(&self, array: &str, request_id: u64) {
        if let Err(error) = self
            .array_inbound
            .catchup_tracker()
            .catchup_sent(array, request_id)
        {
            tracing::warn!(
                array,
                request_id,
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
            .complete_catchup(&msg.array, through, msg.request_id)
            .await
        {
            Ok(true) => tracing::debug!(
                array = %msg.array,
                request_id = ?msg.request_id,
                through = ?through,
                "array catch-up complete; the mark moved up to its end"
            ),
            Ok(false) => tracing::debug!(
                array = %msg.array,
                request_id = ?msg.request_id,
                through = ?through,
                "array catch-up complete; a skipped op still holds the mark"
            ),
            Err(error) => tracing::warn!(
                array = %msg.array,
                request_id = ?msg.request_id,
                %error,
                "SyncDelegate: array catch-up end marker not applied; the mark stays put"
            ),
        }
    }

    fn handle_array_catchup_refused(&self, msg: &ArrayAdvisoryRefusedMsg) {
        if let Err(error) = self
            .array_inbound
            .catchup_tracker()
            .refuse_catchup(&msg.array, msg.request_id)
        {
            tracing::warn!(
                array = %msg.array,
                request_id = ?msg.request_id,
                %error,
                "SyncDelegate: failed to hold the array catch-up mark after a refused catch-up"
            );
        }
    }
}
