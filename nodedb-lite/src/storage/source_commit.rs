//! Owned source storage and infallible prepared publication.

use crate::{
    engine::fts::critical::CriticalCommits,
    error::LiteError,
    storage::{
        engine::{StorageEngine, WriteOp},
        publish_hook::{CommitId, PublishHook},
        publish_notes::PublishNotes,
        source_receipt::{SourceOutcome, SourceReceipt},
    },
};
use std::sync::Arc;

#[cfg(not(target_arch = "wasm32"))]
use crate::sync::outbound::durable_queue::PreparedQueueBatch;

/// The in-memory side of one source commit.
///
/// The executor calls `apply` once the batch is durable, before the reader gate is taken.
/// It calls `expose` with the gate held for write, so no reader sees the batch without it.
/// `expose` is synchronous, takes no tokio lock, never reads the store and never panics.
/// It returns its logs, fences and replaced state as [`PublishNotes`].
pub(crate) trait PreparedSourcePublication: Send + 'static {
    /// Stage work that stays invisible until [`Self::expose`]. The reader gate is free.
    fn apply(&mut self, _commit: CommitId) {}
    /// Make the committed change visible to readers. The reader gate is held for write.
    fn expose(self, commit: CommitId) -> PublishNotes;
    fn abort(self, error: LiteError) -> LiteError;
    fn abandon(self);
}
impl PreparedSourcePublication for () {
    fn expose(self, _commit: CommitId) -> PublishNotes {
        PublishNotes::new()
    }
    fn abort(self, error: LiteError) -> LiteError {
        error
    }
    fn abandon(self) {}
}
impl<P: PreparedSourcePublication, Q: PreparedSourcePublication> PreparedSourcePublication
    for (P, Q)
{
    fn apply(&mut self, commit: CommitId) {
        self.0.apply(commit);
        self.1.apply(commit);
    }
    fn expose(self, commit: CommitId) -> PublishNotes {
        let mut notes = self.0.expose(commit);
        notes.extend(self.1.expose(commit));
        notes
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
    fn apply(&mut self, commit: CommitId) {
        if let Some(publication) = self {
            publication.apply(commit);
        }
    }
    fn expose(self, commit: CommitId) -> PublishNotes {
        match self {
            Some(publication) => publication.expose(commit),
            None => PublishNotes::new(),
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
    fn apply(&mut self, commit: CommitId) {
        for publication in self {
            publication.apply(commit);
        }
    }
    fn expose(self, commit: CommitId) -> PublishNotes {
        let mut notes = PublishNotes::new();
        for publication in self {
            notes.extend(publication.expose(commit));
        }
        notes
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
    fn apply_boxed(&mut self, commit: CommitId);
    fn expose_boxed(self: Box<Self>, commit: CommitId) -> PublishNotes;
    fn abort_boxed(self: Box<Self>, error: LiteError) -> LiteError;
    fn abandon_boxed(self: Box<Self>);
}
impl<P: PreparedSourcePublication> BoxedSourcePublication for P {
    fn apply_boxed(&mut self, commit: CommitId) {
        self.apply(commit);
    }
    fn expose_boxed(self: Box<Self>, commit: CommitId) -> PublishNotes {
        (*self).expose(commit)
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
/// A list of them exposes, aborts or abandons each in list order.
pub(crate) struct AnyPublication(Box<dyn BoxedSourcePublication>);

impl AnyPublication {
    pub(crate) fn new<P: PreparedSourcePublication>(publication: P) -> Self {
        Self(Box::new(publication))
    }
}

impl PreparedSourcePublication for AnyPublication {
    fn apply(&mut self, commit: CommitId) {
        self.0.apply_boxed(commit);
    }
    fn expose(self, commit: CommitId) -> PublishNotes {
        self.0.expose_boxed(commit)
    }
    fn abort(self, error: LiteError) -> LiteError {
        self.0.abort_boxed(error)
    }
    fn abandon(self) {
        self.0.abandon_boxed();
    }
}

/// The publication of one prepared source, run at the storage publication point.
struct SourceHook<P: PreparedSourcePublication> {
    publication: Option<P>,
    notes: PublishNotes,
    ran: bool,
}

impl<P: PreparedSourcePublication> SourceHook<P> {
    fn new(publication: P) -> Self {
        Self {
            publication: Some(publication),
            notes: PublishNotes::new(),
            ran: false,
        }
    }
}

impl<P: PreparedSourcePublication> PublishHook for SourceHook<P> {
    fn after_durable(&mut self, commit: CommitId) {
        if let Some(publication) = &mut self.publication {
            publication.apply(commit);
        }
    }

    fn at_publish(&mut self, commit: CommitId) {
        if let Some(publication) = self.publication.take() {
            self.notes.extend(publication.expose(commit));
        }
        self.ran = true;
    }

    fn ran(&self) -> bool {
        self.ran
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
            let mut hook = SourceHook::new(self.publication);
            let outcome = receipt
                .persist_published(&*self.storage, &self.writes, &mut hook)
                .await;
            match outcome {
                SourceOutcome::Committed => {
                    hook.notes.handle();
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
                    let error = hook.publication.take().abort(error);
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
                    hook.publication.take().abandon();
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
