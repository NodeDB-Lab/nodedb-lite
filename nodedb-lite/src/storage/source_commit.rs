//! Owned source storage and infallible prepared publication.

use crate::{
    engine::fts::critical::CriticalCommits,
    error::LiteError,
    storage::{
        engine::{StorageEngine, WriteOp},
        source_receipt::{SourceOutcome, SourceReceipt},
    },
};
use std::sync::Arc;

#[cfg(not(target_arch = "wasm32"))]
use crate::sync::outbound::durable_queue::PreparedQueueBatch;

pub(crate) trait PreparedSourcePublication: Send + 'static {
    fn publish(self);
    fn abort(self, error: LiteError) -> LiteError;
    fn abandon(self);
}
impl PreparedSourcePublication for () {
    fn publish(self) {}
    fn abort(self, error: LiteError) -> LiteError {
        error
    }
    fn abandon(self) {}
}
impl<P: PreparedSourcePublication, Q: PreparedSourcePublication> PreparedSourcePublication
    for (P, Q)
{
    fn publish(self) {
        self.0.publish();
        self.1.publish();
    }
    fn abort(self, error: LiteError) -> LiteError {
        self.0.abort(self.1.abort(error))
    }
    fn abandon(self) {
        self.0.abandon();
        self.1.abandon();
    }
}
/// An absent publication publishes nothing.
impl<P: PreparedSourcePublication> PreparedSourcePublication for Option<P> {
    fn publish(self) {
        if let Some(publication) = self {
            publication.publish();
        }
    }
    fn abort(self, error: LiteError) -> LiteError {
        match self {
            Some(publication) => publication.abort(error),
            None => error,
        }
    }
    fn abandon(self) {
        if let Some(publication) = self {
            publication.abandon();
        }
    }
}
impl<P: PreparedSourcePublication> PreparedSourcePublication for Vec<P> {
    fn publish(self) {
        for publication in self {
            publication.publish();
        }
    }
    fn abort(self, error: LiteError) -> LiteError {
        self.into_iter()
            .fold(error, |error, publication| publication.abort(error))
    }
    fn abandon(self) {
        for publication in self {
            publication.abandon();
        }
    }
}
/// The boxed form of a prepared publication, so publications of different
/// types share one list.
trait BoxedSourcePublication: Send {
    fn publish_boxed(self: Box<Self>);
    fn abort_boxed(self: Box<Self>, error: LiteError) -> LiteError;
    fn abandon_boxed(self: Box<Self>);
}
impl<P: PreparedSourcePublication> BoxedSourcePublication for P {
    fn publish_boxed(self: Box<Self>) {
        (*self).publish();
    }
    fn abort_boxed(self: Box<Self>, error: LiteError) -> LiteError {
        (*self).abort(error)
    }
    fn abandon_boxed(self: Box<Self>) {
        (*self).abandon();
    }
}

/// A prepared publication of any type.
///
/// A list of them publishes, aborts or abandons each in list order.
pub(crate) struct AnyPublication(Box<dyn BoxedSourcePublication>);

impl AnyPublication {
    pub(crate) fn new<P: PreparedSourcePublication>(publication: P) -> Self {
        Self(Box::new(publication))
    }
}

impl PreparedSourcePublication for AnyPublication {
    fn publish(self) {
        self.0.publish_boxed();
    }
    fn abort(self, error: LiteError) -> LiteError {
        self.0.abort_boxed(error)
    }
    fn abandon(self) {
        self.0.abandon_boxed();
    }
}

pub(crate) struct OwnedPreparedSource<S: StorageEngine, P: PreparedSourcePublication> {
    pub(crate) storage: Arc<S>,
    pub(crate) registry: Arc<CriticalCommits>,
    pub(crate) writes: Vec<WriteOp>,
    pub(crate) publication: P,
    #[cfg(not(target_arch = "wasm32"))]
    pub(crate) queues: Vec<PreparedQueueBatch<S>>,
    pub(crate) guards: Vec<Box<dyn Send>>,
}
impl<S: StorageEngine, P: PreparedSourcePublication> OwnedPreparedSource<S, P> {
    pub(crate) async fn execute(mut self) -> Result<(), LiteError> {
        let registration = match self.registry.register() {
            Ok(registration) => registration,
            Err(error) => return Err(self.publication.abort(error)),
        };
        let receipt = match SourceReceipt::prepare(&*self.storage, &self.registry).await {
            Ok(receipt) => receipt,
            Err(error) => return Err(self.publication.abort(error)),
        };
        #[cfg(not(target_arch = "wasm32"))]
        for queue in &mut self.queues {
            self.writes.extend(queue.take_writes());
        }
        self.writes.push(receipt.write());
        let (send, receive) = tokio::sync::oneshot::channel();
        crate::runtime::spawn(async move {
            let _registration = registration;
            let _guards = self.guards;
            #[cfg(not(target_arch = "wasm32"))]
            for queue in &mut self.queues {
                queue.before_io();
            }
            match receipt.persist(&*self.storage, &self.writes).await {
                SourceOutcome::Committed => {
                    self.publication.publish();
                    #[cfg(not(target_arch = "wasm32"))]
                    for queue in self.queues {
                        queue.publish();
                    }
                    receipt.resolved();
                    let _ = send.send(Ok(()));
                }
                SourceOutcome::Absent(error) => {
                    #[cfg(not(target_arch = "wasm32"))]
                    for queue in self.queues {
                        queue.abort();
                    }
                    let error = self.publication.abort(error);
                    receipt.resolved();
                    let _ = send.send(Err(error));
                }
                SourceOutcome::Unknown(error) => {
                    self.registry.fence(error.to_string());
                    #[cfg(not(target_arch = "wasm32"))]
                    for queue in &mut self.queues {
                        queue.fence_unknown();
                    }
                    let _ = send.send(Err(error));
                    self.registry.closed().await;
                    self.publication.abandon();
                    #[cfg(not(target_arch = "wasm32"))]
                    for queue in self.queues {
                        queue.abandon();
                    }
                    receipt.resolved();
                }
            }
        });
        receive.await.map_err(|error| LiteError::JoinError { detail: format!("source commit task ended without its result: {error}: close and reopen before writing") })?
    }
}
