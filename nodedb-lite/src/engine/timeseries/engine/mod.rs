mod compaction;
pub mod continuous_agg;
pub(crate) mod core;
mod flush;
mod ingest;
mod lifecycle;
pub(crate) mod prepared;
mod query;
mod retention;
pub(crate) mod snapshot;
mod sync;
mod truncate;
mod wal;

pub use compaction::{CompactionResult, MaintenanceResult};
pub use continuous_agg::LiteContinuousAggManager;
pub use core::TimeseriesEngine;
pub(crate) use core::TimeseriesPublished;
pub use flush::{FlushResult, KvFlushEntry};
pub use lifecycle::{
    BackupResult, BudgetAction, BudgetCheckResult, BudgetPolicy, CompactionScheduler,
    DownsamplePlan,
};
pub use query::BucketAggregate;
pub use retention::UnsyncedDropWarning;
pub use wal::WalEntry;

#[cfg(test)]
#[path = "engine_tests.rs"]
mod tests;

#[cfg(all(test, not(target_arch = "wasm32"), feature = "sql"))]
mod prepared_tests;
#[cfg(all(test, not(target_arch = "wasm32"), feature = "sql"))]
mod snapshot_tests;
