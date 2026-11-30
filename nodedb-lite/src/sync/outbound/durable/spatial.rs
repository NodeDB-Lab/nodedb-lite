//! Spatial adapter persistence under the shared durable queue lease.

use super::{
    codec::{self, PendingPayload, invalid},
    operations::MutationFence,
    state::DurableOutboundQueue,
};
use crate::{
    error::LiteError,
    storage::engine::{StorageEngine, WriteOp},
};
use nodedb_types::Namespace;

impl<S: StorageEngine> DurableOutboundQueue<S> {
    pub(crate) async fn read_spatial_key<T: PendingPayload>(
        &self,
        key: &[u8],
    ) -> Result<Option<T>, LiteError> {
        check_namespace(self.namespace)?;
        let _lease = self.enter().await?;
        let Some(payload) = self.storage.get(self.namespace, key).await? else {
            return Ok(None);
        };
        match codec::checked::<T>(key.to_vec(), payload) {
            Ok(entry) => T::decode(&entry.payload).map(Some),
            Err(error) => {
                self.fence(error.to_string());
                Err(error)
            }
        }
    }
    pub(crate) async fn retire_spatial_key<T: PendingPayload>(
        &self,
        key: &[u8],
    ) -> Result<(), LiteError> {
        let Some(entry) = self.read_spatial_key::<T>(key).await? else {
            return Ok(());
        };
        self.retire_terminal(entry).await
    }
    pub(crate) async fn persist_spatial_stamp<T: PendingPayload>(
        &self,
        key: &[u8],
        expected: &T,
    ) -> Result<(), LiteError> {
        check_namespace(self.namespace)?;
        let lease = self.enter().await?;
        let entry = codec::checked::<T>(key.to_vec(), expected.encode()?)?;
        if entry.seq == 0 {
            return Err(LiteError::Sync {
                detail: "spatial pending sequence is zero: assign a sequence before sending".into(),
            });
        }
        let queue = self.clone();
        let expected = expected.clone();
        let (send, receive) = tokio::sync::oneshot::channel();
        crate::runtime::spawn(async move {
            let _lease = lease;
            let mut fence = MutationFence::new(queue.clone());
            let mut unknown = false;
            let result = async {
                let Some(prior) = queue.storage.get(queue.namespace, &entry.key).await? else {
                    return Err(LiteError::Sync { detail: "spatial pending entry retired before sequence persistence: reload the queue before sending".into() });
                };
                let actual = match T::decode(&prior) {
                    Ok(actual) => actual,
                    Err(error) => { queue.fence(error.to_string()); return Err(error); }
                };
                let mut identity = expected;
                identity.set_seq(actual.seq());
                if identity.encode()? != prior {
                    let error = invalid("spatial pending immutable payload changed before sequence persistence");
                    queue.fence(error.to_string());
                    return Err(error);
                }
                if actual.seq() != 0 && actual.seq() != entry.seq {
                    return Err(LiteError::Sync { detail: "spatial pending sequence already differs: reload the queue before sending".into() });
                }
                if prior == entry.payload { return Ok(()); }
                let writes = [WriteOp::Put { ns: queue.namespace, key: entry.key.clone(), value: entry.payload.clone() }];
                match queue.storage.batch_write(&writes).await {
                    Ok(()) => Ok(()),
                    Err(error) => match queue.storage.get(queue.namespace, &entry.key).await {
                        Ok(Some(actual)) if actual == entry.payload => Ok(()),
                        Ok(Some(actual)) if actual == prior => Err(error),
                        actual => {
                            unknown = true;
                            queue.fence(format!("spatial sequence persistence outcome unresolved after {error}: {actual:?}: close and reopen"));
                            Err(LiteError::Storage { detail: "spatial sequence persistence outcome unresolved: close and reopen before syncing".into() })
                        }
                    }
                }
            }.await;
            let _ = send.send(result);
            if unknown {
                queue.closed().await;
            }
            fence.disarm();
        });
        receive.await.map_err(|error| LiteError::JoinError {
            detail: error.to_string(),
        })?
    }
}
fn check_namespace(namespace: Namespace) -> Result<(), LiteError> {
    if !matches!(
        namespace,
        Namespace::SpatialInsertPending | Namespace::SpatialDeletePending
    ) {
        return Err(LiteError::BadRequest {
            detail: "spatial adapter persistence requires a spatial pending namespace".into(),
        });
    }
    Ok(())
}
