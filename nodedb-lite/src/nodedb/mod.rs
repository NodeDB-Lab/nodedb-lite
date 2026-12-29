#[cfg(feature = "array")]
mod array;
#[cfg(all(feature = "array", feature = "sql"))]
mod array_load;
#[cfg(any(feature = "vector", feature = "graph"))]
mod batch;
pub mod collection;
pub(crate) mod convert;
mod core;
pub mod definitions;
mod diagnostic;
mod document_ids;
#[cfg(feature = "graph")]
pub(crate) mod graph_edges;
#[cfg(all(feature = "vector", feature = "fts", feature = "graph"))]
pub mod graph_rag;
mod health;
pub(crate) mod lock_ext;
#[cfg(feature = "sql")]
mod purge;
mod read_snapshot;
mod remote_row;
#[cfg(feature = "sql")]
mod session;
#[cfg(not(target_arch = "wasm32"))]
mod sync_delegate;
pub(crate) mod trait_impl;

#[cfg(feature = "sql")]
pub use crate::query::document_ops::purge::PurgeOutcome;
pub use collection::{CollectionMeta, TransactionOp};
pub(crate) use core::KvOverlay;
pub use core::kv_local::KvLocalState;
pub use core::{NodeDbLite, SyncGate};
pub use diagnostic::DiagnosticDump;
#[cfg(all(feature = "vector", feature = "fts", feature = "graph"))]
pub use graph_rag::{GraphRagParams, HybridSearchParams};
pub use health::{HealthStatus, OverallStatus};
pub(crate) use lock_ext::LockExt;
pub use read_snapshot::ReadSnapshot;
pub use remote_row::RemoteRow;
#[cfg(feature = "sql")]
pub use session::{LiteSession, Transaction, TxnStatus};
#[cfg(all(feature = "vector", feature = "sql"))]
pub use trait_impl::BatchItem;

pub(crate) use core::{
    append_crdt_state_write, append_incremental_crdt_queue_metadata, check_write_pressure,
};
