//! Serialized durable outbound admission and publication.

#[path = "durable/codec.rs"]
mod codec;
#[path = "durable/discard.rs"]
mod discard;
#[path = "durable/operations.rs"]
mod operations;
#[path = "durable/prepared.rs"]
mod prepared;
#[path = "durable/spatial.rs"]
mod spatial;
#[path = "durable/state.rs"]
mod state;

#[path = "durable/adapter.rs"]
mod adapter;
pub(crate) use adapter::PayloadQueue;
pub(crate) use codec::{PendingPayload, decode_payload, encode_payload};
pub use prepared::PreparedQueueBatch;
pub use state::{DurableEntry, DurableOutboundQueue};

#[cfg(test)]
#[path = "durable/tests.rs"]
mod tests;

#[cfg(test)]
#[path = "durable/test_storage.rs"]
pub(crate) mod test_storage;

#[cfg(test)]
#[path = "durable/identity_rejection_tests.rs"]
mod identity_rejection_tests;
#[cfg(test)]
#[path = "durable/identity_values.rs"]
mod identity_values;
#[cfg(test)]
#[path = "durable/kv_identity_tests.rs"]
mod kv_identity_tests;
#[cfg(test)]
#[path = "durable/value_identity_tests.rs"]
mod value_identity_tests;
