// SPDX-License-Identifier: Apache-2.0

//! Durable vector operations retain insertion/deletion order across restart.

#[path = "vector/ack.rs"]
mod ack;
#[path = "vector/admission.rs"]
mod admission;
#[path = "vector/counts.rs"]
mod counts;
#[path = "vector/prepared.rs"]
mod prepared;
#[path = "vector/recovery.rs"]
mod recovery;
#[path = "vector/state.rs"]
mod state;
#[path = "vector/transport.rs"]
mod transport;
#[path = "vector/types.rs"]
mod types;

pub use prepared::PreparedVectorBatch;
pub use state::VectorOutbound;
pub use types::{PendingVectorDelete, PendingVectorInsert, PendingVectorOperation};

#[cfg(test)]
#[path = "vector/tests.rs"]
mod tests;

#[cfg(test)]
#[path = "vector/ordering_tests.rs"]
mod ordering_tests;
#[cfg(test)]
#[path = "vector/test_storage.rs"]
pub(crate) mod test_storage;

#[cfg(test)]
#[path = "vector/lifecycle_tests.rs"]
mod lifecycle_tests;

#[cfg(test)]
#[path = "vector/counts_tests.rs"]
mod counts_tests;

#[cfg(test)]
#[path = "vector/prepared_tests.rs"]
mod prepared_tests;
