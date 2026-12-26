// SPDX-License-Identifier: Apache-2.0

//! Cached durable counts refresh only after exceptional ACK outcomes.

use super::{FtsOutbound, state::index, types::invalid};
use crate::{error::LiteError, nodedb::lock_ext::LockExt, storage::engine::StorageEngine};
use nodedb_types::Namespace;

impl<S: StorageEngine> FtsOutbound<S> {
    pub(super) async fn refresh_dirty(&self) -> Result<(), LiteError> {
        for ns in [Namespace::FtsIndexPending, Namespace::FtsDeletePending] {
            let kind = index(ns)?;
            if !self.shared.state.lock_or_recover().dirty[kind] {
                continue;
            }
            let mut count = 0u64;
            let mut cursor: Option<Vec<u8>> = None;
            loop {
                let keys = self
                    .storage
                    .scan_keys_range(ns, cursor.as_deref(), None, 256)
                    .await?;
                if keys.is_empty() {
                    break;
                }
                let mut previous = cursor.as_deref();
                for key in &keys {
                    if key.len() != 8
                        || key.as_slice() == [0; 8]
                        || previous.is_some_and(|prior| key.as_slice() <= prior)
                    {
                        return Err(invalid("count scan contains an invalid or unordered key"));
                    }
                    count = count
                        .checked_add(1)
                        .ok_or_else(|| invalid("pending count exceeds u64"))?;
                    previous = Some(key);
                }
                if let Some(last) = keys.last() {
                    let mut after = last.clone();
                    after.push(0);
                    cursor = Some(after);
                }
            }
            let mut state = self.shared.state.lock_or_recover();
            state.durable[kind] = count;
            state.dirty[kind] = false;
            self.shared.sync_full(&state);
        }
        Ok(())
    }
    pub async fn pending_index_count(&self) -> Result<u64, LiteError> {
        self.pending_count(Namespace::FtsIndexPending).await
    }
    pub async fn pending_delete_count(&self) -> Result<u64, LiteError> {
        self.pending_count(Namespace::FtsDeletePending).await
    }
    async fn pending_count(&self, ns: Namespace) -> Result<u64, LiteError> {
        let kind = index(ns)?;
        {
            let state = self.shared.state.lock_or_recover();
            state.check()?;
            if !state.dirty[kind] {
                return Ok(state.durable[kind]);
            }
        }
        let _lease = self.shared.io.lock().await;
        self.refresh_dirty().await?;
        Ok(self.shared.state.lock_or_recover().durable[kind])
    }
}
