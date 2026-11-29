//! Removal of every queued entry of a collection Origin purged.

use super::{codec::PendingPayload, prepared::PreparedQueueBatch, state::DurableOutboundQueue};
use crate::{error::LiteError, storage::engine::StorageEngine};

impl<S: StorageEngine> DurableOutboundQueue<S> {
    /// Stage the removal of every queued entry of `collection`, sent or
    /// not, for a source batch the caller commits.
    ///
    /// The batch holds this queue's IO lease until it resolves, so no stamp
    /// or ACK changes the queue between the read and the commit. A queue
    /// holding none stages no write.
    pub(crate) async fn prepare_discard(
        &self,
        collection: &str,
    ) -> Result<PreparedQueueBatch<S>, LiteError> {
        let lease = self.enter().await?;
        let keys = self
            .entries_leased()
            .await?
            .into_iter()
            .filter(|entry| entry.collection == collection)
            .map(|entry| entry.key)
            .collect();
        self.prepare_removal_leased(lease, keys)
    }

    /// Retire every queued entry of `collection`, sent or not, with no ACK.
    /// Origin purged the collection, so none of them can apply. Returns the
    /// batch IDs retired. A queue holding none changes nothing.
    pub(crate) async fn discard_collection<T: PendingPayload>(
        &self,
        collection: &str,
    ) -> Result<Vec<u64>, LiteError> {
        let mut retired = Vec::new();
        for payload in self.payloads().await? {
            let entry = T::decode(&payload)?;
            if entry.collection() != collection {
                continue;
            }
            let batch_id = entry.batch_id();
            self.retire_terminal(entry).await?;
            retired.push(batch_id);
        }
        Ok(retired)
    }
}
