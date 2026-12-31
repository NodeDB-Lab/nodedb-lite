// SPDX-License-Identifier: Apache-2.0

//! The [`LiteConfig`] struct and its defaults.

use serde::{Deserialize, Serialize};

use super::defaults::{
    default_argon2_m_cost, default_argon2_p_cost, default_argon2_t_cost, default_array_percent,
    default_auto_compact_ms, default_auto_flush_ms, default_buffer_pool_pages,
    default_columnar_percent, default_document_percent, default_fts_percent,
    default_kv_cache_capacity, default_kv_percent, default_kv_ttl_sweep_ms,
    default_outbound_queue_cap, default_query_percent, default_sparse_percent,
    default_spatial_percent, default_strict_percent, default_sync_enabled,
    default_timeseries_percent,
};
use super::open_mode::OpenMode;
use crate::storage::corruption::CorruptionPolicy;
use crate::storage::snapshot::SnapshotLimits;

/// Runtime configuration for a NodeDB-Lite instance.
///
/// All percentage fields express a fraction of `memory_budget` allocated to
/// the corresponding engine. The remaining percentage is headroom (untracked).
///
/// # Example
/// ```
/// use nodedb_lite::config::LiteConfig;
///
/// let cfg = LiteConfig {
///     memory_budget: 256 * 1024 * 1024, // 256 MiB
///     ..LiteConfig::default()
/// };
/// ```
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LiteConfig {
    /// Total memory budget in bytes. Default: 100 MiB.
    pub memory_budget: usize,

    /// Percentage of `memory_budget` reserved for HNSW vector index. Default: 40.
    pub hnsw_percent: usize,

    /// Percentage of `memory_budget` reserved for CSR graph index. Default: 15.
    pub csr_percent: usize,

    /// Percentage of `memory_budget` reserved for Loro CRDT engine. Default: 15.
    pub loro_percent: usize,

    /// Percentage of `memory_budget` reserved for query scratch space. Default: 8.
    #[serde(default = "default_query_percent")]
    pub query_percent: usize,

    /// Percentage of `memory_budget` reserved for the key-value engine. Default: 2.
    #[serde(default = "default_kv_percent")]
    pub kv_percent: usize,

    /// Percentage of `memory_budget` reserved for the schemaless document engine. Default: 2.
    #[serde(default = "default_document_percent")]
    pub document_percent: usize,

    /// Percentage of `memory_budget` reserved for the strict document engine. Default: 2.
    #[serde(default = "default_strict_percent")]
    pub strict_percent: usize,

    /// Percentage of `memory_budget` reserved for the columnar engine. Default: 2.
    #[serde(default = "default_columnar_percent")]
    pub columnar_percent: usize,

    /// Percentage of `memory_budget` reserved for the timeseries engine. Default: 1.
    #[serde(default = "default_timeseries_percent")]
    pub timeseries_percent: usize,

    /// Percentage of `memory_budget` reserved for the spatial engine. Default: 1.
    #[serde(default = "default_spatial_percent")]
    pub spatial_percent: usize,

    /// Percentage of `memory_budget` reserved for the full-text search engine. Default: 8.
    #[serde(default = "default_fts_percent")]
    pub fts_percent: usize,

    /// Percentage of `memory_budget` reserved for the array engine. Default: 1.
    #[serde(default = "default_array_percent")]
    pub array_percent: usize,

    /// Percentage of `memory_budget` reserved for the sparse-vector metadata engine. Default: 1.
    #[serde(default = "default_sparse_percent")]
    pub sparse_percent: usize,

    /// Open the durable outbound sync queues. Default: `true`.
    ///
    /// When `true`, KV, columnar, timeseries, vector, FTS and spatial writes
    /// record themselves in their outbound queue, and the push loop sends
    /// them to Origin. Schemaless documents queue Loro deltas, and each
    /// collection persists as a Loro checkpoint with its history.
    ///
    /// When `false`, the store is local-only:
    /// - No write queues anything for Origin. Open removes every queued
    ///   document delta.
    /// - Each schemaless document persists as one row holding its current
    ///   value. A delete removes the row, so storage keeps no old value and
    ///   no deleted document id.
    /// - In-memory documents are rebuilt from their current values when
    ///   their history grows, at open, and on compaction.
    ///
    /// The cost: no sync, and no version history. CRDT version reads,
    /// version vectors, delta export, restore and compaction at a version
    /// return `Unsupported`.
    ///
    /// The mode can change between opens. Opening local-only converts a Loro
    /// store to rows. Opening with sync converts rows to Loro checkpoints,
    /// adopts a new peer id, and queues every document for push. History
    /// starts at that open. Each conversion commits in one batch.
    #[serde(default = "default_sync_enabled")]
    pub sync_enabled: bool,

    /// Argon2id memory cost in KiB. Default: 19 MiB (19_456 KiB).
    /// Corresponds to the OWASP recommended minimum for interactive login.
    #[serde(default = "default_argon2_m_cost")]
    pub argon2_m_cost: u32,

    /// Argon2id iteration count. Default: 2.
    #[serde(default = "default_argon2_t_cost")]
    pub argon2_t_cost: u32,

    /// Argon2id parallelism lanes. Default: 1.
    #[serde(default = "default_argon2_p_cost")]
    pub argon2_p_cost: u32,

    /// Maximum entries in the in-memory KV read cache. Default: 10_000.
    ///
    /// Each entry holds the raw encoded value (typically ~80 bytes for a
    /// 64-byte payload + 8-byte TTL framing), so 10 000 entries ≈ 800 KB.
    ///
    /// A value of 0 is rejected at open time; use 1 as the effective minimum.
    #[serde(default = "default_kv_cache_capacity")]
    pub kv_cache_capacity: usize,

    /// Number of pages held in pagedb's in-memory buffer pool. Default: 1024 (4 MiB at 4 KiB pages).
    ///
    /// A value of 0 is rejected by [`LiteConfig::validate`]. Can also be set via
    /// the `NODEDB_LITE_BUFFER_POOL_PAGES` environment variable.
    ///
    /// Scope:
    /// - Read once when storage opens. Path/OPFS constructors, snapshot restore,
    ///   and corruption recovery pass this value to pagedb.
    /// - A caller that opens storage itself passes it through
    ///   [`PagedbOpenConfig`](crate::PagedbOpenConfig).
    #[serde(default = "default_buffer_pool_pages")]
    pub buffer_pool_pages: usize,

    /// Interval between background KV TTL expiration sweeps, in milliseconds.
    /// Default: 60_000 (one minute).
    ///
    /// When non-zero, opening a writable database spawns a background task that
    /// removes expired KV entries in bounded batches across ticks. Set to 0 to
    /// disable background sweeps and rely on lazy expiry or manual
    /// `kv_compact_expired`. Can also be set via `NODEDB_LITE_KV_TTL_SWEEP_MS`.
    #[serde(default = "default_kv_ttl_sweep_ms")]
    pub kv_ttl_sweep_ms: u64,

    /// Maximum number of pending entries in each durable outbound queue
    /// (columnar and timeseries). Default: 100_000.
    ///
    /// When a queue reaches this cap, write operations return
    /// [`LiteError::Backpressure`] until the sync transport drains entries.
    /// This bounds RAM usage to the key/pointer overhead regardless of how
    /// long the device stays offline; the payloads themselves are on disk.
    ///
    /// Can also be set via the `NODEDB_LITE_OUTBOUND_QUEUE_CAP` environment
    /// variable.
    #[serde(default = "default_outbound_queue_cap")]
    pub outbound_queue_cap: usize,

    /// Scheduled interval between background flushes, in milliseconds. Default: 1000 (one second).
    ///
    /// Opening a database starts a task that applies buffered document, CRDT, and KV state and persists derived checkpoints.
    /// Scheduling delays and storage errors prevent a hard wall-clock durability bound.
    /// The task stops when the last database handle disappears.
    ///
    /// Strict row writes commit before success. Native filesystem pagedb commits survive reopening without an explicit flush.
    /// Generic storage backends provide their own commit durability guarantees.
    /// Unindexed KV puts and all KV deletes remain buffered. Indexed KV puts and SQL KV writes commit directly.
    /// Derived checkpoint maintenance remains separate from strict commits. Later maintenance errors do not roll back committed rows.
    ///
    /// Set to 0 to disable background flushing. Call `flush()` before dropping buffered state.
    #[serde(default = "default_auto_flush_ms")]
    pub auto_flush_ms: u64,

    /// Interval between automatic background compactions, in milliseconds.
    /// Default: 0 (disabled).
    ///
    /// When non-zero, opening a database spawns a background task that
    /// compacts every `auto_compact_ms` milliseconds, reclaiming dead pages
    /// and truncating the backing file to bound on-disk growth. A tick
    /// repacks the store only when its free pages reach one in four of its
    /// allocated pages. An explicit `compact()` always repacks.
    /// Unlike auto-flush this is **opt-in**: compaction is a heavier operation
    /// (it repacks B+ trees and truncates the file, and no-ops while a reader
    /// pins the reclaimable range), so it is not imposed on every embedder by
    /// default.
    ///
    /// Enable it when writing one commit per entry (where the deferred-free
    /// list would otherwise grow unbounded). A much larger interval than
    /// `auto_flush_ms` is appropriate — e.g. minutes, not seconds. Set to 0 to
    /// leave compaction fully manual via `compact()`.
    #[serde(default = "default_auto_compact_ms")]
    pub auto_compact_ms: u64,

    /// What to do when the store being opened cannot be read.
    /// Default: [`CorruptionPolicy::FailClosed`].
    ///
    /// The default refuses to open and leaves the damaged store untouched, so
    /// an embedder that has no Origin to re-sync from does not silently start
    /// against an empty database. Selecting
    /// [`CorruptionPolicy::DiscardStoreAndRecreate`] is a statement that the
    /// data can be rebuilt from somewhere else.
    #[serde(default)]
    pub corruption_policy: CorruptionPolicy,

    /// Overwrite freed storage, so a deleted value does not stay in the
    /// store files. Default: `false`.
    ///
    /// With this on, pagedb zero-fills a freed `main.db` page once nothing
    /// reads it. It also zero-fills a removed segment file, spill file or
    /// scratch image, and a replaced `main.db` image, before their space is
    /// released. [`NodeDbLite::compact`](crate::NodeDbLite::compact) and
    /// [`NodeDbLite::document_purge`](crate::NodeDbLite::document_purge)
    /// free the pages a delete leaves.
    ///
    /// Scope:
    /// - A page that retained commit history still holds stays intact until
    ///   that history is released.
    /// - Overwriting in place does not guarantee physical erasure on
    ///   copy-on-write filesystems or on SSDs, which can keep old blocks.
    ///   Full-disk encryption with a discarded key is the guarantee there.
    /// - The flag is read once, when the storage opens. The path
    ///   constructors and snapshot restore pass it to pagedb. A caller that
    ///   opens the storage itself passes it to
    ///   `PagedbStorageDefault::open_configured` or
    ///   `PagedbStorageMem::open_in_memory_configured`.
    #[serde(default)]
    pub secure_delete: bool,

    /// What a path or OPFS open does with the store it names. Default:
    /// [`OpenMode::Create`].
    ///
    /// - `Create` creates a missing store.
    /// - `OpenExisting` fails on a missing store and creates nothing.
    /// - `ReadOnly` opens an existing store and writes nothing to it.
    ///
    /// An open over a storage engine the caller built reads the access from
    /// that engine. There `ReadOnly` requires a read-only engine.
    #[serde(default)]
    pub open_mode: OpenMode,

    /// Limits applied to open snapshot pins (`max_open`, `max_age_ms`,
    /// `max_retained_bytes`, and `compaction_starvation`).
    #[serde(default)]
    pub snapshot_limits: SnapshotLimits,
}

impl Default for LiteConfig {
    fn default() -> Self {
        Self {
            memory_budget: 100 * 1024 * 1024, // 100 MiB
            hnsw_percent: 40,
            csr_percent: 15,
            loro_percent: 15,
            query_percent: default_query_percent(),
            kv_percent: default_kv_percent(),
            document_percent: default_document_percent(),
            strict_percent: default_strict_percent(),
            columnar_percent: default_columnar_percent(),
            timeseries_percent: default_timeseries_percent(),
            spatial_percent: default_spatial_percent(),
            fts_percent: default_fts_percent(),
            array_percent: default_array_percent(),
            sparse_percent: default_sparse_percent(),
            sync_enabled: true,
            outbound_queue_cap: default_outbound_queue_cap(),
            argon2_m_cost: default_argon2_m_cost(),
            argon2_t_cost: default_argon2_t_cost(),
            argon2_p_cost: default_argon2_p_cost(),
            kv_cache_capacity: default_kv_cache_capacity(),
            buffer_pool_pages: default_buffer_pool_pages(),
            kv_ttl_sweep_ms: default_kv_ttl_sweep_ms(),
            auto_flush_ms: default_auto_flush_ms(),
            auto_compact_ms: default_auto_compact_ms(),
            corruption_policy: CorruptionPolicy::FailClosed,
            secure_delete: false,
            open_mode: OpenMode::Create,
            snapshot_limits: SnapshotLimits::default(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_config() {
        let cfg = LiteConfig::default();
        assert_eq!(cfg.memory_budget, 100 * 1024 * 1024);
        assert_eq!(cfg.hnsw_percent, 40);
        assert_eq!(cfg.csr_percent, 15);
        assert_eq!(cfg.loro_percent, 15);
        assert_eq!(cfg.query_percent, 8);
        assert_eq!(cfg.kv_percent, 2);
        assert_eq!(cfg.document_percent, 2);
        assert_eq!(cfg.strict_percent, 2);
        assert_eq!(cfg.columnar_percent, 2);
        assert_eq!(cfg.timeseries_percent, 1);
        assert_eq!(cfg.spatial_percent, 1);
        assert_eq!(cfg.fts_percent, 8);
        assert_eq!(cfg.array_percent, 1);
        assert_eq!(cfg.sparse_percent, 1);
        assert_eq!(cfg.argon2_m_cost, 19_456);
        assert_eq!(cfg.argon2_t_cost, 2);
        assert_eq!(cfg.argon2_p_cost, 1);
        assert_eq!(cfg.auto_flush_ms, 1_000);
        // Auto-compaction is opt-in: disabled by default.
        assert_eq!(cfg.auto_compact_ms, 0);
        assert_eq!(cfg.buffer_pool_pages, 1_024);
        assert_eq!(cfg.kv_ttl_sweep_ms, 60_000);
        assert!(!cfg.secure_delete);
        assert_eq!(cfg.open_mode, OpenMode::Create);
        assert_eq!(cfg.snapshot_limits, SnapshotLimits::default());
    }

    #[test]
    fn serde_roundtrip() {
        let cfg = LiteConfig::default();
        let json = sonic_rs::to_string(&cfg).unwrap();
        let parsed: LiteConfig = sonic_rs::from_str(&json).unwrap();
        assert_eq!(parsed, cfg);

        let with_custom = LiteConfig {
            snapshot_limits: SnapshotLimits {
                max_open: 32,
                max_age_ms: 5_000,
                max_retained_bytes: 1_048_576,
                compaction_starvation: 2,
            },
            ..LiteConfig::default()
        };
        let custom_json = sonic_rs::to_string(&with_custom).unwrap();
        let parsed_custom: LiteConfig = sonic_rs::from_str(&custom_json).unwrap();
        assert_eq!(parsed_custom, with_custom);
    }
}
