// SPDX-License-Identifier: Apache-2.0

//! Owned ordered spills retain their staged prefix until storage proves its outcome.

use super::{FtsOutbound, FtsPreparedBatch};
use crate::{
    error::LiteError,
    nodedb::lock_ext::LockExt,
    storage::engine::{StorageEngine, WriteOp},
};
use nodedb_types::Namespace;
use std::sync::Arc;
use tokio::sync::OwnedMutexGuard;

impl<S: StorageEngine> FtsOutbound<S> {
    /// Whether the in-memory staging buffer has entries waiting to spill.
    pub fn has_staged(&self) -> bool {
        !self.shared.state.lock_or_recover().staged.is_empty()
    }

    pub async fn flush_staging(&self) -> Result<(), LiteError> {
        let lease = Arc::clone(&self.shared.io).lock_owned().await;
        self.spill_with_lease(lease).await
    }
    pub(super) async fn spill_with_lease(
        &self,
        lease: OwnedMutexGuard<()>,
    ) -> Result<(), LiteError> {
        self.refresh_dirty().await?;
        {
            let state = self.shared.state.lock_or_recover();
            state.check()?;
            if state.staged.is_empty() {
                return Ok(());
            }
        }
        let batch = FtsPreparedBatch::capture(
            Arc::clone(&self.storage),
            Arc::clone(&self.shared),
            lease,
            Vec::new(),
            u64::MAX,
        )?;
        let (send, receive) = tokio::sync::oneshot::channel();
        crate::runtime::spawn(async move {
            let _ = send.send(persist(batch).await);
        });
        receive.await.map_err(|error| LiteError::JoinError {
            detail: format!(
                "FTS outbound spill task stopped: {error}; close and reopen before retrying"
            ),
        })?
    }
}
async fn persist<S: StorageEngine>(mut batch: FtsPreparedBatch<S>) -> Result<(), LiteError> {
    let writes = batch.take_writes();
    batch.before_io();
    let result = batch.storage.batch_write(&writes).await;
    if let Err(error) = result {
        let mut expected = true;
        let mut prior = true;
        for write in &writes {
            if let WriteOp::Put { ns, key, value } = write {
                match batch.storage.get(*ns, key).await {
                    Ok(actual) => {
                        expected &= actual.as_ref() == Some(value);
                        let previous = if *ns == Namespace::Meta {
                            batch.prior_high_water.as_ref()
                        } else {
                            None
                        };
                        prior &= actual.as_ref() == previous;
                    }
                    Err(_) => {
                        expected = false;
                        prior = false;
                    }
                }
            }
        }
        if !expected {
            if prior {
                batch.abort();
                return Err(error);
            }
            batch.fence_unknown();
            return Err(LiteError::Storage {
                detail: format!(
                    "FTS spill outcome is unresolved after {error}; close and reopen before writing or syncing text"
                ),
            });
        }
    }
    batch.publish();
    Ok(())
}
