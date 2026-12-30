// SPDX-License-Identifier: Apache-2.0

//! FTS outbound ownership and durable transport wiring.

mod ack;
mod batch;
mod counts;
#[cfg(test)]
mod injected;
#[cfg(test)]
mod legacy_tests;
#[cfg(test)]
mod ordering_tests;
mod prepared;
#[cfg(test)]
mod prepared_tests;
mod purge;
mod recovery;
#[cfg(all(test, feature = "sql"))]
mod source_publication_tests;
mod spill;
mod staging;
mod state;
mod transport;
mod types;

pub use batch::FtsPreparedBatch;
pub use prepared::PreparedFtsEntries;
pub use state::FtsOutbound;
pub use types::{PendingFtsDelete, PendingFtsIndex, PendingFtsOperation};
