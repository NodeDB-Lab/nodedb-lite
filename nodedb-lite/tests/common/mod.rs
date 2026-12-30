//! Shared helpers for the integration test crates.
//!
//! Each test crate declares `pub mod common;`. The `pub` path from the crate
//! root makes every helper reachable, so a crate that uses only some helpers
//! gets no `dead_code` or `unused_imports` warnings for the rest.

#[cfg(feature = "array")]
pub mod array_wire;
#[cfg(feature = "array")]
pub mod clock;
pub mod crdt_unit;
#[cfg(feature = "array")]
pub mod harness;
#[cfg(feature = "array")]
pub mod mock_array;
#[cfg(feature = "array")]
pub mod mock_delegate;
#[cfg(feature = "fts")]
mod mock_fts;
pub mod mock_vector;
#[cfg(feature = "array")]
pub mod ops;
pub mod origin;
#[cfg(feature = "array")]
pub mod schema;
pub mod sql;
pub mod ws_origin;

#[cfg(feature = "array")]
pub use clock::{hlc, hlc1, hlc2, replica};
#[cfg(feature = "array")]
pub use harness::{SyncHarness, make_outbound_harness};
#[cfg(feature = "array")]
pub use mock_delegate::MockDelegate;
#[cfg(feature = "array")]
pub use ops::{delete_op, erase_op, put_op};
#[cfg(feature = "array")]
pub use schema::simple_schema;
pub use ws_origin::MockOrigin;
