//! Core `TimeseriesEngine` struct, constructors, and accessors.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use nodedb_codec::gorilla::GorillaDecoder;
use nodedb_types::timeseries::{
    PartitionMeta, SeriesCatalog, SeriesId, TieredPartitionConfig, TimeRange,
};

use super::continuous_agg::LiteContinuousAggManager;
use super::ingest::{DownsampleAccumulator, IngestRateEstimator};
use super::query::BucketAggregate;
use super::wal::WalEntry;
use crate::error::LiteError;
use crate::nodedb::LockExt;

/// Immutable CoW snapshot of published timeseries collections and continuous aggregates.
#[derive(Clone, Default)]
pub struct TimeseriesPublished {
    pub(super) collections: HashMap<String, Arc<CollectionTs>>,
    pub(crate) continuous_agg_mgr: Arc<LiteContinuousAggManager>,
}

impl TimeseriesPublished {
    pub(crate) fn scan(
        &self,
        collection: &str,
        range: &TimeRange,
    ) -> Result<Vec<(i64, f64, SeriesId)>, LiteError> {
        super::query::scan_collections(&self.collections, collection, range)
    }

    pub(crate) fn aggregate_by_bucket(
        &self,
        collection: &str,
        range: &TimeRange,
        bucket_ms: i64,
    ) -> Result<Vec<BucketAggregate>, LiteError> {
        super::query::aggregate_collections_by_bucket(
            &self.collections,
            collection,
            range,
            bucket_ms,
        )
    }

    pub(crate) fn continuous_agg_mgr(&self) -> &LiteContinuousAggManager {
        &self.continuous_agg_mgr
    }
}

/// Lite timeseries engine.
///
/// Not `Send` — owned by a single task. The `NodeDbLite` wrapper handles
/// async bridging.
#[derive(serde::Serialize, serde::Deserialize)]
pub struct TimeseriesEngine {
    #[serde(skip)]
    pub(super) preparation: Arc<tokio::sync::Mutex<()>>,
    #[serde(skip)]
    pub(super) reservations: Vec<nodedb_mem::ReservationToken>,
    pub(super) seen_lsns: std::collections::HashSet<(String, u64)>,
    #[serde(with = "super::snapshot::arc_map")]
    pub(super) collections: HashMap<String, Arc<CollectionTs>>,
    pub(super) catalog: SeriesCatalog,
    pub(super) config: TieredPartitionConfig,
    pub(super) sync_watermarks: HashMap<SeriesId, u64>,
    pub(super) next_sync_lsn: u64,
    #[serde(skip)]
    pub(super) battery_state: nodedb_types::timeseries::BatteryState,
    #[serde(with = "super::snapshot::pairs")]
    pub(super) downsample_accumulators: HashMap<(String, SeriesId), DownsampleAccumulator>,
    pub(super) wal_entries: Vec<WalEntry>,
    pub(super) wal_flush_watermark: u64,
    pub(super) wal_seq: u64,
    pub(super) rate_estimator: IngestRateEstimator,
    pub(super) bulk_import_active: bool,
    /// Continuous aggregate manager: auto-refreshes on flush.
    #[serde(with = "super::snapshot::arc_value")]
    pub(crate) continuous_agg_mgr: Arc<LiteContinuousAggManager>,
    #[serde(skip)]
    pub(super) published: Arc<Mutex<Arc<TimeseriesPublished>>>,
}

/// Per-collection timeseries state.
#[derive(Clone, serde::Serialize, serde::Deserialize)]
pub(super) struct CollectionTs {
    pub timestamps: Vec<i64>,
    #[serde(with = "super::snapshot::float_vec")]
    pub values: Vec<f64>,
    pub series_ids: Vec<SeriesId>,
    pub memory_bytes: usize,
    pub partitions: Vec<FlushedPartition>,
    pub dirty: bool,
}

/// A flushed partition stored in the KV store.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub(super) struct FlushedPartition {
    pub meta: PartitionMeta,
    pub key_prefix: String,
    pub ts_block: Vec<u8>,
    pub val_block: Vec<u8>,
    pub series_block: Vec<u8>,
}

impl CollectionTs {
    pub fn new() -> Self {
        Self {
            timestamps: Vec::with_capacity(4096),
            values: Vec::with_capacity(4096),
            series_ids: Vec::with_capacity(4096),
            dirty: false,
            memory_bytes: 0,
            partitions: Vec::new(),
        }
    }

    pub fn row_count(&self) -> usize {
        self.timestamps.len()
    }
}

impl Default for TimeseriesEngine {
    fn default() -> Self {
        Self::new()
    }
}

impl TimeseriesEngine {
    /// Create with Lite defaults.
    pub fn new() -> Self {
        Self::with_config(TieredPartitionConfig::lite_defaults())
    }

    /// Create with custom config.
    pub fn with_config(config: TieredPartitionConfig) -> Self {
        Self {
            preparation: Arc::new(tokio::sync::Mutex::new(())),
            seen_lsns: Default::default(),
            reservations: Vec::new(),
            collections: HashMap::new(),
            catalog: SeriesCatalog::new(),
            config,
            sync_watermarks: HashMap::new(),
            next_sync_lsn: 1,
            battery_state: nodedb_types::timeseries::BatteryState::Unknown,
            downsample_accumulators: HashMap::new(),
            wal_entries: Vec::new(),
            wal_flush_watermark: 0,
            wal_seq: 0,
            rate_estimator: IngestRateEstimator::new(),
            bulk_import_active: false,
            continuous_agg_mgr: Arc::new(LiteContinuousAggManager::new()),
            published: Arc::new(Mutex::new(Arc::new(TimeseriesPublished::default()))),
        }
    }

    pub(crate) fn published_handle(&self) -> Arc<Mutex<Arc<TimeseriesPublished>>> {
        Arc::clone(&self.published)
    }

    pub(crate) fn swap_published(&self) -> Arc<TimeseriesPublished> {
        let next = Arc::new(TimeseriesPublished {
            collections: self.collections.clone(),
            continuous_agg_mgr: Arc::clone(&self.continuous_agg_mgr),
        });
        let mut guard = self.published.lock_or_recover();
        std::mem::replace(&mut *guard, next)
    }

    pub(crate) fn sync_published(&self) {
        drop(self.swap_published());
    }

    #[cfg(not(target_arch = "wasm32"))]
    pub(crate) fn partition_counts(&self) -> HashMap<String, usize> {
        self.collections
            .iter()
            .map(|(name, coll)| (name.clone(), coll.partitions.len()))
            .collect()
    }

    /// Update battery state (called by host application).
    pub fn set_battery_state(&mut self, state: nodedb_types::timeseries::BatteryState) {
        self.battery_state = state;
    }

    pub fn collection_names(&self) -> Vec<&str> {
        self.collections.keys().map(|s| s.as_str()).collect()
    }

    pub fn row_count(&self, collection: &str) -> usize {
        self.collections
            .get(collection)
            .map(|c| c.row_count())
            .unwrap_or(0)
    }

    pub fn memory_bytes(&self, collection: &str) -> usize {
        self.collections
            .get(collection)
            .map(|c| c.memory_bytes)
            .unwrap_or(0)
    }

    pub fn partition_count(&self, collection: &str) -> usize {
        self.collections
            .get(collection)
            .map(|c| c.partitions.len())
            .unwrap_or(0)
    }

    pub fn catalog(&self) -> &SeriesCatalog {
        &self.catalog
    }

    pub fn config(&self) -> &TieredPartitionConfig {
        &self.config
    }

    /// Decode a flushed timestamp block (Gorilla-encoded).
    pub fn decode_timestamps(block: &[u8]) -> Vec<i64> {
        let Ok(mut dec) = GorillaDecoder::new(block) else {
            return Vec::new();
        };
        dec.decode_all().into_iter().map(|(ts, _)| ts).collect()
    }

    /// Decode a flushed value block (Gorilla-encoded).
    pub fn decode_values(block: &[u8]) -> Vec<f64> {
        let Ok(mut dec) = GorillaDecoder::new(block) else {
            return Vec::new();
        };
        dec.decode_all().into_iter().map(|(_, v)| v).collect()
    }

    /// Decode a flushed series_id block (raw LE u64).
    pub fn decode_series_ids(block: &[u8]) -> Vec<SeriesId> {
        block
            .as_chunks::<8>()
            .0
            .iter()
            .map(|chunk| u64::from_le_bytes(*chunk))
            .collect()
    }
}
