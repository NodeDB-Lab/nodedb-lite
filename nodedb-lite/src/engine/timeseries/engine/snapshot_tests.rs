// SPDX-License-Identifier: Apache-2.0

//! Snapshot CoW isolation and structural-epoch invalidation tests for `TimeseriesEngine`.

use std::sync::Arc;

use nodedb_types::Value;
use nodedb_types::error::ErrorCode;
use nodedb_types::timeseries::{AggFunction, AggregateExpr, ContinuousAggregateDef, RefreshPolicy};

use super::lifecycle::BudgetPolicy;
use crate::engine::timeseries::{TimeseriesMaintenance, TimeseriesMaintenanceResult};
use crate::error::LiteError;
use crate::nodedb::LockExt;
use crate::query::meta_ops::{
    handle_list_continuous_aggregates, handle_query_aggregate_last_value,
    handle_query_aggregate_last_values, handle_query_aggregate_watermark,
    handle_register_continuous_aggregate, temporal::enforce_retention_admitted,
};
use crate::query::timeseries_ops::{
    reads::{ScanParams, scan},
    truncate::truncate,
    writes::ingest,
};
use crate::storage::engine::StorageEngine;
use crate::storage::pinned_read::SharedPin;
use crate::storage::snapshot_scope::with_snapshot_scope;
use crate::{LiteConfig, NodeDbLite, PagedbStorageMem};

async fn open_test_db() -> Arc<NodeDbLite<PagedbStorageMem>> {
    let storage = PagedbStorageMem::open_in_memory().await.expect("storage");
    NodeDbLite::open_with_config(
        storage,
        LiteConfig {
            auto_flush_ms: 0,
            auto_compact_ms: 0,
            ..LiteConfig::default()
        },
    )
    .await
    .expect("open db")
}

fn agg_def(name: &str, source: &str) -> ContinuousAggregateDef {
    ContinuousAggregateDef {
        database_id: nodedb_types::id::DatabaseId::DEFAULT.as_u64(),
        name: name.into(),
        source: source.into(),
        bucket_interval: "60000ms".into(),
        bucket_interval_ms: 60_000,
        group_by: Vec::new(),
        aggregates: vec![
            AggregateExpr {
                function: AggFunction::Sum,
                source_column: "value".into(),
                output_column: "value_sum".into(),
            },
            AggregateExpr {
                function: AggFunction::Count,
                source_column: "*".into(),
                output_column: "row_count".into(),
            },
        ],
        refresh_policy: RefreshPolicy::OnFlush,
        retention_period_ms: 0,
        stale: false,
        incarnation: nodedb_types::Hlc::ZERO,
    }
}

fn raw_scan_params() -> ScanParams {
    ScanParams {
        time_range: (0, i64::MAX),
        projection: vec!["ts".into(), "value".into()],
        limit: 0,
        bucket_interval_ms: 0,
        aggregates: Vec::new(),
        gap_fill: String::new(),
        output_columns: Vec::new(),
    }
}

#[tokio::test]
#[allow(clippy::await_holding_lock)]
async fn snapshot_isolates_timeseries_ingest_flush_truncate_and_continuous_aggs() {
    let db = open_test_db().await;
    handle_register_continuous_aggregate(&db.query_engine, agg_def("metrics_1m", "metrics"))
        .await
        .expect("register agg");

    // Seed two flushed samples (1000ms, 2000ms) -> continuous agg bucket 0 has sum=30.0.
    ingest(
        &db.query_engine,
        "metrics",
        b"cpu value=10.0 1000000000\ncpu value=20.0 2000000000",
        "ilp",
        None,
        &[],
    )
    .await
    .expect("seed flushed");
    assert!(matches!(
        db.timeseries_maintenance(TimeseriesMaintenance::Flush {
            collection: "metrics".into(),
        })
        .await
        .expect("flush 1"),
        TimeseriesMaintenanceResult::Flush(Some(_))
    ));

    // Add one buffered sample (3000ms) before pinning.
    ingest(
        &db.query_engine,
        "metrics",
        b"cpu value=5.0 3000000000",
        "ilp",
        None,
        &[],
    )
    .await
    .expect("seed buffered");

    let pin = SharedPin::new(
        db.storage
            .begin_snapshot_read(&db.fts_state.commits.snapshots)
            .await
            .expect("begin snapshot"),
    );

    // Mutate after capture: ingest in a new bucket, flush, and register another aggregate.
    ingest(
        &db.query_engine,
        "metrics",
        b"cpu value=100.0 65000000000",
        "ilp",
        None,
        &[],
    )
    .await
    .expect("post-pin ingest");
    assert!(matches!(
        db.timeseries_maintenance(TimeseriesMaintenance::Flush {
            collection: "metrics".into(),
        })
        .await
        .expect("flush 2"),
        TimeseriesMaintenanceResult::Flush(Some(_))
    ));
    handle_register_continuous_aggregate(&db.query_engine, agg_def("metrics_extra", "metrics"))
        .await
        .expect("register extra agg");

    // Hold `Mutex<TimeseriesEngine>` across scoped reads to prove lock-free CoW reads.
    let writer_guard = db.timeseries.lock_or_recover();
    with_snapshot_scope(SharedPin::clone(&pin), async {
        let raw = scan(&db.query_engine, "metrics", raw_scan_params()).expect("scoped raw scan");
        assert_eq!(
            raw.rows,
            vec![
                vec![Value::Integer(1_000), Value::Float(10.0)],
                vec![Value::Integer(2_000), Value::Float(20.0)],
                vec![Value::Integer(3_000), Value::Float(5.0)],
            ]
        );

        let listed = handle_list_continuous_aggregates(&db.query_engine)
            .await
            .expect("scoped list aggs");
        assert_eq!(listed.rows, vec![vec![Value::String("metrics_1m".into())]]);

        let wm = handle_query_aggregate_watermark(&db.query_engine, "metrics_1m")
            .await
            .expect("scoped watermark");
        assert_eq!(wm.rows, vec![vec![Value::Integer(0)]]);

        let last_vals = handle_query_aggregate_last_values(&db.query_engine, "metrics")
            .await
            .expect("scoped last_values");
        assert_eq!(
            last_vals.rows,
            vec![vec![
                Value::String("metrics_1m".into()),
                Value::String(String::new()),
                Value::Integer(0),
                Value::Float(30.0),
                Value::Integer(2),
            ]]
        );

        let last_one = handle_query_aggregate_last_value(&db.query_engine, "metrics", 0)
            .await
            .expect("scoped last_value");
        assert_eq!(last_one.rows, last_vals.rows);

        let shown = db
            .query_engine
            .execute_sql("SHOW CONTINUOUS AGGREGATES FOR metrics")
            .await
            .expect("scoped show aggs");
        assert_eq!(shown.rows.len(), 1);
        assert_eq!(shown.rows[0][0], Value::String("metrics_1m".into()));
        assert_eq!(shown.rows[0][7], Value::Integer(0));
    })
    .await;
    drop(writer_guard);

    // Truncate post-capture; pinned reader still sees all three pre-truncate samples.
    truncate(&db.query_engine, "metrics")
        .await
        .expect("truncate");
    with_snapshot_scope(SharedPin::clone(&pin), async {
        let raw = scan(&db.query_engine, "metrics", raw_scan_params()).expect("still pre-truncate");
        assert_eq!(raw.rows.len(), 3);
    })
    .await;

    // Outside the scope, truncate and post-pin aggregate updates are visible.
    let latest_raw = scan(&db.query_engine, "metrics", raw_scan_params()).expect("latest raw");
    assert!(latest_raw.rows.is_empty());
    let latest_wm = handle_query_aggregate_watermark(&db.query_engine, "metrics_1m")
        .await
        .expect("latest wm");
    assert_eq!(latest_wm.rows, vec![vec![Value::Integer(60_000)]]);
    let latest_list = handle_list_continuous_aggregates(&db.query_engine)
        .await
        .expect("latest list");
    assert_eq!(latest_list.rows.len(), 2);

    db.shutdown().await;
}

#[tokio::test]
async fn timeseries_maintenance_retention_and_compact_invalidate_open_pins() {
    let db = open_test_db().await;
    db.timeseries
        .lock_or_recover()
        .config
        .compaction_partition_threshold = 1;
    db.timeseries.lock_or_recover().config.retention_period_ms = 1_000;

    let seed_flush = |ts_ns: i64| {
        let db = Arc::clone(&db);
        async move {
            ingest(
                &db.query_engine,
                "m",
                format!("cpu value=1.0 {ts_ns}").as_bytes(),
                "ilp",
                None,
                &[],
            )
            .await
            .expect("ingest");
            db.timeseries_maintenance(TimeseriesMaintenance::Flush {
                collection: "m".into(),
            })
            .await
            .expect("flush");
        }
    };

    // Seed three partitions so Compact / RunMaintenance / EnforceBudget can merge them.
    seed_flush(1_000_000_000).await;
    seed_flush(2_000_000_000).await;
    seed_flush(3_000_000_000).await;

    let capture = || {
        let db = Arc::clone(&db);
        async move {
            SharedPin::new(
                db.storage
                    .begin_snapshot_read(&db.fts_state.commits.snapshots)
                    .await
                    .expect("pin"),
            )
        }
    };

    // 1. Compact invalidates pin.
    let pin_compact = capture().await;
    assert!(matches!(
        db.timeseries_maintenance(TimeseriesMaintenance::Compact {
            collection: "m".into(),
        })
        .await
        .expect("compact"),
        TimeseriesMaintenanceResult::Compaction(Some(_))
    ));
    assert!(matches!(
        pin_compact.check_collection("m"),
        Err(LiteError::SnapshotInvalidated { ref collection }) if collection == "m"
    ));

    // 2. RunMaintenance invalidates pin.
    seed_flush(4_000_000_000).await;
    seed_flush(5_000_000_000).await;
    let pin_maint = capture().await;
    let maint = db
        .timeseries_maintenance(TimeseriesMaintenance::RunMaintenance {
            collection: "m".into(),
        })
        .await
        .expect("run_maintenance");
    assert!(matches!(
        maint,
        TimeseriesMaintenanceResult::Maintenance(ref r) if r.compaction.is_some()
    ));
    assert!(matches!(
        pin_maint.check_collection("m"),
        Err(LiteError::SnapshotInvalidated { ref collection }) if collection == "m"
    ));

    // 3. EnforceBudget(Compact) invalidates pin.
    seed_flush(6_000_000_000).await;
    seed_flush(7_000_000_000).await;
    let pin_budget = capture().await;
    db.timeseries_maintenance(TimeseriesMaintenance::EnforceBudget {
        bytes: 1,
        policy: BudgetPolicy::Compact,
    })
    .await
    .expect("enforce_budget");
    assert!(matches!(
        pin_budget.check_collection("m"),
        Err(LiteError::SnapshotInvalidated { ref collection }) if collection == "m"
    ));

    // 4. PurgeBefore, Retention, RetentionWithSync, and enforce_retention_admitted invalidate pins.
    seed_flush(50_000_000_000).await;
    let pin_purge = capture().await;
    db.timeseries_maintenance(TimeseriesMaintenance::PurgeBefore {
        collection: "m".into(),
        cutoff_ms: 10_000,
    })
    .await
    .expect("purge_before");
    assert!(matches!(
        pin_purge.check_collection("m"),
        Err(LiteError::SnapshotInvalidated { ref collection }) if collection == "m"
    ));

    let pin_ret = capture().await;
    db.timeseries_maintenance(TimeseriesMaintenance::Retention { now_ms: 100_000 })
        .await
        .expect("retention");
    assert!(matches!(
        pin_ret.check_collection("m"),
        Err(LiteError::SnapshotInvalidated { ref collection }) if collection == "m"
    ));

    seed_flush(200_000_000_000).await;
    let pin_ret_sync = capture().await;
    db.timeseries_maintenance(TimeseriesMaintenance::RetentionWithSync { now_ms: 300_000 })
        .await
        .expect("retention_with_sync");
    assert!(matches!(
        pin_ret_sync.check_collection("m"),
        Err(LiteError::SnapshotInvalidated { ref collection }) if collection == "m"
    ));

    seed_flush(400_000_000_000).await;
    let pin_sql_ret = capture().await;
    enforce_retention_admitted(&db.query_engine, None, "m", 1_000, 500_000)
        .await
        .expect("enforce_retention_admitted");
    let err = with_snapshot_scope(pin_sql_ret, async {
        scan(&db.query_engine, "m", raw_scan_params())
    })
    .await
    .expect_err("retention invalidates scoped scan");
    assert_eq!(
        nodedb_types::error::NodeDbError::from(err).code(),
        ErrorCode::WRITE_CONFLICT
    );

    db.shutdown().await;
}
