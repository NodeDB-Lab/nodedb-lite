// SPDX-License-Identifier: Apache-2.0

//! Durable outbound sequence assignment and terminal acknowledgement.

mod codec;
mod durability;
mod pending;
mod tracker;

pub(crate) use pending::{PendingRetirement, PendingStamp};
pub use tracker::StreamSeqTracker;
pub(crate) use tracker::persisted_last_assigned;

#[cfg(test)]
mod pending_tests;
#[cfg(test)]
mod test_storage;
#[cfg(test)]
mod tests;
