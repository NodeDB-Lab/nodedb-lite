// SPDX-License-Identifier: Apache-2.0
//! Typed outbound participants share the source receipt lifecycle.

use crate::storage::engine::{StorageEngine, WriteOp};
use crate::sync::outbound::fts::FtsPreparedBatch;
use crate::sync::outbound::{durable_queue::PreparedQueueBatch, vector::PreparedVectorBatch};

pub(crate) enum PreparedOutboundBatch<S: StorageEngine> {
    Native(PreparedQueueBatch<S>),
    Vector(PreparedVectorBatch),
    /// A text batch a source prepares itself, such as a document purge.
    Fts(FtsPreparedBatch<S>),
}
impl<S: StorageEngine> PreparedOutboundBatch<S> {
    pub(crate) fn take_writes(&mut self) -> Vec<WriteOp> {
        match self {
            Self::Native(batch) => batch.take_writes(),
            Self::Vector(batch) => batch.take_writes(),
            Self::Fts(batch) => batch.take_writes(),
        }
    }
    pub(crate) fn before_io(&mut self) {
        match self {
            Self::Native(batch) => batch.before_io(),
            Self::Vector(batch) => batch.before_io(),
            Self::Fts(batch) => batch.before_io(),
        }
    }
    pub(crate) fn publish(self) {
        match self {
            Self::Native(batch) => batch.publish(),
            Self::Vector(batch) => batch.publish(),
            Self::Fts(batch) => batch.publish(),
        }
    }
    pub(crate) fn abort(self) {
        match self {
            Self::Native(batch) => batch.abort(),
            Self::Vector(batch) => batch.abort(),
            Self::Fts(batch) => batch.abort(),
        }
    }
    pub(crate) fn fence_unknown(&mut self) {
        match self {
            Self::Native(batch) => batch.fence_unknown(),
            Self::Vector(batch) => batch.fence_unknown(),
            Self::Fts(batch) => batch.fence_unknown(),
        }
    }
    pub(crate) fn abandon(self) {
        match self {
            Self::Native(batch) => batch.abandon(),
            Self::Vector(batch) => batch.abandon(),
            Self::Fts(batch) => batch.abandon(),
        }
    }
}
