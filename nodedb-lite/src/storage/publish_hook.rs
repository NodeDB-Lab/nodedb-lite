// SPDX-License-Identifier: Apache-2.0

//! In-memory publication that runs at a storage commit's publication point.

pub use pagedb::CommitId;

use crate::storage::snapshot::OrdinalDraws;

/// The commit id a hook receives from an engine that numbers no commits.
///
/// Pagedb never passes it to a hook: every pagedb commit is numbered 1 or above.
pub const UNNUMBERED_COMMIT: CommitId = CommitId::new(0);

/// Work a caller runs at the publication points of one atomic batch.
///
/// The pagedb engine runs each hook inside the commit:
/// - `after_durable` runs once the commit header is durable. Readers still see the prior commit.
/// - `at_publish` runs right after the new snapshot is published. The reader gate is held for write.
///   No reader is admitted while it runs. A reader admitted after it pins this commit.
///
/// Rules for code under the gate:
/// - The hook is synchronous. It takes no tokio lock and awaits nothing.
/// - The hook never reads the same store. A read there deadlocks on the held gate.
/// - The hook never panics. A panic in either hook poisons the store handle.
/// - The hook keeps replaced state alive and drops it after the commit returns.
///   A large drop under the gate delays every reader admission.
///
/// A commit that fails before its header is durable runs neither hook.
/// A durable commit that cannot be published poisons the handle and never runs `at_publish`.
///
/// Other engines run both hooks after their batch write returns, with [`UNNUMBERED_COMMIT`].
pub trait PublishHook: Send {
    /// The commit header naming `commit` is durable. Readers still see the prior commit.
    fn after_durable(&mut self, _commit: CommitId) {}

    /// The snapshot naming `commit` is visible. New readers pin it.
    fn at_publish(&mut self, commit: CommitId);

    /// Whether `at_publish` has run.
    fn ran(&self) -> bool;

    /// The ordinals the write admission behind this commit drew.
    /// `None` when no admission stamps the commit.
    fn draws(&self) -> Option<&OrdinalDraws> {
        None
    }
}

/// Run `hook`'s publication of `commit`, then publish its admission's draws.
///
/// On the pagedb engine both run under the reader gate.
/// A capture after the gate pairs `commit` with those ordinals.
pub(crate) fn publish_at(hook: &mut dyn PublishHook, commit: CommitId) {
    hook.at_publish(commit);
    if let Some(draws) = hook.draws() {
        draws.publish();
    }
}

/// Run both hooks for a commit outside any storage gate, with [`UNNUMBERED_COMMIT`].
pub(crate) fn publish_unnumbered(hook: &mut dyn PublishHook) {
    hook.after_durable(UNNUMBERED_COMMIT);
    publish_at(hook, UNNUMBERED_COMMIT);
}

/// Records every commit id each hook receives.
#[cfg(test)]
#[derive(Default)]
pub(crate) struct RecordedHook {
    pub durable: Vec<CommitId>,
    pub published: Vec<CommitId>,
}

#[cfg(test)]
impl PublishHook for RecordedHook {
    fn after_durable(&mut self, commit: CommitId) {
        self.durable.push(commit);
    }

    fn at_publish(&mut self, commit: CommitId) {
        self.published.push(commit);
    }

    fn ran(&self) -> bool {
        !self.published.is_empty()
    }
}
