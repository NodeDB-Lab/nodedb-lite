//! Removal of every queued entry of a collection Origin purged.

use super::{codec::PendingPayload, state::DurableOutboundQueue};
use crate::{error::LiteError, storage::engine::StorageEngine};

impl<S: StorageEngine> DurableOutboundQueue<S> {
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
