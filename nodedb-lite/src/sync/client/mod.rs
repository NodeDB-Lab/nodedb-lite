//! WebSocket sync client for edge ↔ Origin communication.

mod announce;
mod array_push;
mod config;
mod delta;
mod handshake;
mod incarnation;
mod maintenance;
mod receive;
mod row_push_reject;
mod state;
mod status;
mod token;

pub(crate) use array_push::{ARRAY_PUSH_WINDOW, AnnounceStep, TickPlan};
pub use config::{SyncConfig, SyncState, TokenProvider};
pub(crate) use incarnation::{IncarnationChange, is_incarnation_mismatch};
pub use state::SyncClient;
pub use status::SyncFault;
