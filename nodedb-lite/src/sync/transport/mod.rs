//! WebSocket transport — the runtime side of Lite ↔ Origin sync.
//!
//! Public surface is intentionally tiny: callers spawn [`run_sync_loop`]
//! once, after constructing a [`SyncDelegate`](crate::sync::SyncDelegate) that bridges the running
//! `NodeDbLite` to the transport's read/write callbacks. Everything else
//! (handshake, dispatch, per-engine push, ping keepalive) is private.
//!
//! Compiled only with the `sync` feature. The `SyncDelegate` trait lives in
//! [`crate::sync::delegate`] and compiles without it.
//!
//! Module map:
//!
//! - `connect`   — single-attempt connect + handshake
//! - `receive`   — inbound frame receive loop and frame header decode
//! - `inbound_body` — inbound frame body decode, with the undecodable-body log
//! - `dispatch`  — inbound message dispatch table
//! - `dispatch_delta` — `DeltaAck` and `DeltaReject` handling
//! - `dispatch_acks` — columnar, vector, FTS and timeseries ack handling
//! - `dispatch_kv` — `KvPushAck` handling
//! - `dispatch_spatial` — `SpatialInsertAck` and `SpatialDeleteAck` handling
//! - `dispatch_purge` — `CollectionPurged` and `DatabaseResync` handling
//! - `dispatch_array` — `ArrayReject`, array push-window `PingPong`, and the
//!   catch-up an undecodable array frame forces
//! - `dispatch_schema` — collection schema answers, incarnation rejects, token hint
//! - `dispatch_snapshot` — shape snapshots and collection resyncs, applied to rows
//! - `push`      — outbound delta + per-engine push loops, plus ping keepalive
//! - `run`       — the reconnecting sync loop

mod connect;
mod dispatch;
mod dispatch_acks;
mod dispatch_array;
mod dispatch_delta;
mod dispatch_kv;
mod dispatch_purge;
mod dispatch_schema;
mod dispatch_snapshot;
mod dispatch_spatial;
mod inbound_body;
mod push;
mod receive;
mod run;

pub use run::run_sync_loop;
