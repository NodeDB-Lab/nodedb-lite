// SPDX-License-Identifier: Apache-2.0

//! Disabled `SyncArrayCatchUpDelegate` impl when the `array` feature is compiled out.

#[cfg(not(target_arch = "wasm32"))]
use nodedb_types::sync::wire::{ArrayAdvisoryRefusedMsg, ArrayCatchupCompleteMsg};

#[cfg(not(target_arch = "wasm32"))]
use crate::nodedb::core::NodeDbLite;
#[cfg(not(target_arch = "wasm32"))]
use crate::storage::engine::StorageEngine;

#[cfg(not(target_arch = "wasm32"))]
#[async_trait::async_trait]
impl<S: StorageEngine> crate::sync::SyncArrayCatchUpDelegate for NodeDbLite<S> {
    fn array_catchup_sent(&self, _array: &str, _request_id: u64) {}

    async fn handle_array_catchup_complete(&self, _msg: &ArrayCatchupCompleteMsg) {}

    fn handle_array_catchup_refused(&self, _msg: &ArrayAdvisoryRefusedMsg) {}
}
