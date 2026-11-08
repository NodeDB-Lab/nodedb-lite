//! Explicit native source maintenance commands and results.

#[cfg(not(target_arch = "wasm32"))]
use super::engine::TimeseriesEngine;
use super::engine::{
    BudgetCheckResult, BudgetPolicy, CompactionResult, FlushResult, MaintenanceResult,
    UnsyncedDropWarning, WalEntry,
};
#[cfg(not(target_arch = "wasm32"))]
use crate::error::LiteError;
use nodedb_types::timeseries::SeriesId;
use std::collections::HashMap;

/// A native mutation committed through the database source receipt.
pub enum TimeseriesMaintenance {
    Flush {
        collection: String,
    },
    PurgeBefore {
        collection: String,
        cutoff_ms: i64,
    },
    Retention {
        now_ms: i64,
    },
    RetentionWithSync {
        now_ms: i64,
    },
    Compact {
        collection: String,
    },
    RunMaintenance {
        collection: String,
    },
    EnforceBudget {
        bytes: u64,
        policy: BudgetPolicy,
    },
    ApplyDownsample {
        collection: String,
        partition: FlushResult,
    },
    AcknowledgeSync {
        collection: String,
        max_synced_ts: u64,
    },
    ImportWatermarks(HashMap<SeriesId, u64>),
    AssignSyncLsn,
    AdvanceWalWatermark(u64),
    CompactWal,
    ReplayWal(Vec<WalEntry>),
}

/// The result produced by a committed native maintenance command.
pub enum TimeseriesMaintenanceResult {
    Flush(Option<FlushResult>),
    Dropped(Vec<String>),
    Retention {
        dropped: Vec<String>,
        warnings: Vec<UnsyncedDropWarning>,
    },
    Compaction(Option<CompactionResult>),
    Maintenance(MaintenanceResult),
    Budget(BudgetCheckResult),
    Lsn(u64),
    Applied,
}

#[cfg(not(target_arch = "wasm32"))]
impl TimeseriesMaintenance {
    pub(crate) fn apply(
        self,
        native: &mut TimeseriesEngine,
    ) -> Result<TimeseriesMaintenanceResult, LiteError> {
        use TimeseriesMaintenanceResult as Result;
        Ok(match self {
            Self::Flush { collection } => Result::Flush(native.flush(&collection)),
            Self::PurgeBefore {
                collection,
                cutoff_ms,
            } => Result::Dropped(native.purge_before_ms(&collection, cutoff_ms)),
            Self::Retention { now_ms } => Result::Dropped(native.apply_retention(now_ms)),
            Self::RetentionWithSync { now_ms } => {
                let (dropped, warnings) = native.apply_retention_with_sync(now_ms);
                Result::Retention { dropped, warnings }
            }
            Self::Compact { collection } => {
                Result::Compaction(native.compact_partitions(&collection))
            }
            Self::RunMaintenance { collection } => {
                Result::Maintenance(native.run_maintenance(&collection))
            }
            Self::EnforceBudget { bytes, policy } => {
                Result::Budget(native.enforce_storage_budget(bytes, policy))
            }
            Self::ApplyDownsample {
                collection,
                partition,
            } => {
                native.replace_partition(&collection, partition)?;
                Result::Applied
            }
            Self::AcknowledgeSync {
                collection,
                max_synced_ts,
            } => {
                native.acknowledge_sync(&collection, max_synced_ts);
                Result::Applied
            }
            Self::ImportWatermarks(watermarks) => {
                native.import_watermarks(watermarks);
                Result::Applied
            }
            Self::AssignSyncLsn => Result::Lsn(native.assign_sync_lsn()),
            Self::AdvanceWalWatermark(watermark) => {
                native.advance_wal_watermark(watermark);
                Result::Applied
            }
            Self::CompactWal => {
                native.compact_wal();
                Result::Applied
            }
            Self::ReplayWal(entries) => {
                if let Some(entry) = entries
                    .iter()
                    .find(|entry| native.catalog().get(entry.series_id).is_none())
                {
                    return Err(LiteError::BadRequest {
                        detail: format!(
                            "native WAL replay names unknown series {}: ingest its series before replay",
                            entry.series_id
                        ),
                    });
                }
                native.replay_wal(&entries);
                Result::Applied
            }
        })
    }
}
