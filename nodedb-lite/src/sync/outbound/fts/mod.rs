// SPDX-License-Identifier: Apache-2.0

//! FTS outbound ownership and durable transport wiring.

#[cfg(test)]
use state::injected;
mod prepared;
#[cfg(test)]
mod prepared_tests;
mod recovery;
mod spill;
mod staging;
mod state;
mod transport;
mod types;

pub use prepared::PreparedFtsEntries;
pub use state::FtsOutbound;
pub use types::{PendingFtsDelete, PendingFtsIndex};
