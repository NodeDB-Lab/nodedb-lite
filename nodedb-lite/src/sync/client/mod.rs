//! WebSocket sync client for edge ↔ Origin communication.

mod announce;
mod array_push;
mod config;
mod delta;
mod engine_reject;
mod handshake;
mod incarnation;
mod maintenance;
mod purge;
mod receive;
mod resync_queue;
mod row_push_reject;
mod shape_reject;
mod shape_subscribe;
mod state;
mod status;
mod token;

pub(crate) use array_push::{ARRAY_PUSH_WINDOW, AnnounceStep, TickPlan};
pub use config::{SyncConfig, SyncState, TokenProvider};
pub(crate) use engine_reject::EngineRejection;
pub(crate) use incarnation::{IncarnationChange, is_incarnation_mismatch};
pub(crate) use shape_reject::ShapeRejectOutcome;
pub use state::SyncClient;
pub use status::SyncFault;
