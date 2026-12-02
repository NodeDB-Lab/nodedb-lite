//! Native source publication and atomic outbound outcomes.

use super::{TimeseriesEngine, prepared::PreparedTimeseriesMutation};
use crate::{
    engine::fts::critical::CriticalCommits,
    nodedb::LockExt,
    query::engine::test_governor,
    storage::engine::StorageEngine,
    sync::outbound::{
        TimeseriesOutbound,
        durable_queue::test_storage::{InterruptedStorage, Interruption},
    },
};
use nodedb_types::{
    Namespace, Value,
    timeseries::{MetricSample, TimeRange},
};
use std::sync::{Arc, Mutex};
use std::time::Duration;

async fn setup() -> (
    Arc<InterruptedStorage>,
    Arc<Mutex<TimeseriesEngine>>,
    Arc<CriticalCommits>,
    Arc<TimeseriesOutbound<InterruptedStorage>>,
) {
    let storage = Arc::new(InterruptedStorage::new().await);
    let queue = Arc::new(
        TimeseriesOutbound::open(Arc::clone(&storage))
            .await
            .unwrap(),
    );
    (
        storage,
        Arc::new(Mutex::new(TimeseriesEngine::new())),
        Arc::new(CriticalCommits::default()),
        queue,
    )
}

async fn prepare(
    live: &Arc<Mutex<TimeseriesEngine>>,
    commits: &Arc<CriticalCommits>,
    timestamp_ms: i64,
) -> PreparedTimeseriesMutation {
    let mut prepared = PreparedTimeseriesMutation::prepare(Arc::clone(live), commits)
        .await
        .unwrap();
    prepared.candidate.ingest_metric(
        "metrics",
        "cpu",
        vec![("host".into(), "a".into())],
        MetricSample {
            timestamp_ms,
            value: 7.5,
        },
    );
    prepared
}

#[tokio::test]
async fn committed_receipt_publishes_native_values_catalog_aggregates_and_queue() {
    let (storage, live, commits, queue) = setup().await;
    let prepared = prepare(&live, &commits, 100).await;
    let batch = queue
        .prepare_rows(
            "metrics",
            vec!["ts".into(), "value".into()],
            vec![vec![Value::Integer(100), Value::Float(7.5)]],
        )
        .await
        .unwrap();
    storage.interrupt(Interruption::Committed);
    prepared
        .commit(
            Arc::clone(&storage),
            Arc::clone(&commits),
            vec![batch],
            test_governor(),
            None,
        )
        .await
        .unwrap();
    let restored = TimeseriesEngine::restore(storage.as_ref()).await.unwrap();
    assert_eq!(
        restored
            .scan("metrics", &TimeRange::new(0, 1000))
            .expect("native rows"),
        live.lock_or_recover()
            .scan("metrics", &TimeRange::new(0, 1000))
            .expect("native rows")
    );
    assert_eq!(
        restored
            .aggregate_by_bucket("metrics", &TimeRange::new(0, 1000), 1000)
            .expect("native rows"),
        vec![(0, 1, 7.5, 7.5, 7.5)]
    );
    let (_, key, _) = restored.catalog().entries().next().unwrap();
    assert_eq!(key.metric, "cpu");
    assert_eq!(key.tags, vec![("host".into(), "a".into())]);
    let pending = queue.drain_batch(10).await.unwrap();
    assert_eq!(pending.len(), 1);
    assert_eq!(
        pending[0].1.rows,
        vec![vec![Value::Integer(100), Value::Float(7.5)]]
    );
    assert_eq!(
        TimeseriesOutbound::open(storage)
            .await
            .unwrap()
            .len()
            .await
            .unwrap(),
        1
    );
}

#[tokio::test]
async fn absent_receipt_preserves_native_source_and_queue() {
    let (storage, live, commits, queue) = setup().await;
    let prepared = prepare(&live, &commits, 100).await;
    let batch = queue
        .prepare_rows("metrics", vec![], vec![vec![]])
        .await
        .unwrap();
    storage.interrupt(Interruption::Absent);
    assert!(
        prepared
            .commit(
                Arc::clone(&storage),
                Arc::clone(&commits),
                vec![batch],
                test_governor(),
                None,
            )
            .await
            .is_err()
    );
    assert_eq!(live.lock_or_recover().row_count("metrics"), 0);
    assert_eq!(live.lock_or_recover().catalog().len(), 0);
    assert_eq!(queue.len().await.unwrap(), 0);
    assert_eq!(
        TimeseriesEngine::restore(storage.as_ref())
            .await
            .unwrap()
            .row_count("metrics"),
        0
    );
}

#[tokio::test]
async fn queue_cap_refusal_drops_private_native_candidate() {
    let (storage, live, commits, _) = setup().await;
    let queue = TimeseriesOutbound::open_with_cap(Arc::clone(&storage), 0)
        .await
        .unwrap();
    let prepared = prepare(&live, &commits, 100).await;
    assert!(
        queue
            .prepare_rows("metrics", vec![], vec![vec![]])
            .await
            .is_err()
    );
    drop(prepared);
    assert_eq!(live.lock_or_recover().row_count("metrics"), 0);
    assert_eq!(
        storage.count(Namespace::TimeseriesPending).await.unwrap(),
        0
    );
    assert_eq!(
        TimeseriesEngine::restore(storage.as_ref())
            .await
            .unwrap()
            .row_count("metrics"),
        0
    );
}

#[tokio::test]
async fn caller_cancellation_retains_native_preparation_until_publication_and_shutdown_drain() {
    let (storage, live, commits, queue) = setup().await;
    let prepared = prepare(&live, &commits, 100).await;
    let batch = queue
        .prepare_rows("metrics", vec![], vec![vec![]])
        .await
        .unwrap();
    storage.interrupt(Interruption::Pause);
    let task = tokio::spawn(prepared.commit(
        Arc::clone(&storage),
        Arc::clone(&commits),
        vec![batch],
        test_governor(),
        None,
    ));
    storage.entered.notified().await;
    assert_eq!(live.lock_or_recover().row_count("metrics"), 0);
    task.abort();
    let preparation = live.lock_or_recover().preparation();
    assert!(preparation.try_lock().is_err());
    let mut drain = Box::pin(commits.drain());
    assert!(
        tokio::time::timeout(Duration::from_millis(20), &mut drain)
            .await
            .is_err()
    );
    storage.resume.notify_one();
    tokio::time::timeout(Duration::from_secs(2), drain)
        .await
        .unwrap();
    assert_eq!(live.lock_or_recover().row_count("metrics"), 1);
    assert_eq!(queue.len().await.unwrap(), 1);
    assert_eq!(
        TimeseriesEngine::restore(storage.as_ref())
            .await
            .unwrap()
            .row_count("metrics"),
        1
    );
}

#[tokio::test]
async fn unknown_receipt_fences_source_reads_writes_and_queue_until_close() {
    let (storage, live, commits, queue) = setup().await;
    let prepared = prepare(&live, &commits, 100).await;
    let batch = queue
        .prepare_rows("metrics", vec![], vec![vec![]])
        .await
        .unwrap();
    storage.interrupt(Interruption::Unknown);
    assert!(
        prepared
            .commit(
                Arc::clone(&storage),
                Arc::clone(&commits),
                vec![batch],
                test_governor(),
                None,
            )
            .await
            .is_err()
    );
    assert!(commits.check_readable().is_err());
    assert!(
        PreparedTimeseriesMutation::prepare(Arc::clone(&live), &commits)
            .await
            .is_err()
    );
    assert!(queue.len().await.is_err());
    assert_eq!(live.lock_or_recover().row_count("metrics"), 0);
    let preparation = live.lock_or_recover().preparation();
    assert!(preparation.try_lock().is_err());
    tokio::time::timeout(Duration::from_secs(2), commits.drain())
        .await
        .unwrap();
    assert!(preparation.try_lock().is_ok());
}

#[tokio::test]
async fn concurrent_same_series_preparations_preserve_both_commits() {
    let (storage, live, commits, _) = setup().await;
    let first = prepare(&live, &commits, 100).await;
    let mut second = Box::pin(PreparedTimeseriesMutation::prepare(
        Arc::clone(&live),
        &commits,
    ));
    assert!(
        tokio::time::timeout(Duration::from_millis(20), &mut second)
            .await
            .is_err()
    );
    first
        .commit(
            Arc::clone(&storage),
            Arc::clone(&commits),
            vec![],
            test_governor(),
            None,
        )
        .await
        .unwrap();
    let mut second = second.await.unwrap();
    second.candidate.ingest_metric(
        "metrics",
        "cpu",
        vec![("host".into(), "a".into())],
        MetricSample {
            timestamp_ms: 200,
            value: 2.5,
        },
    );
    second
        .commit(
            Arc::clone(&storage),
            Arc::clone(&commits),
            vec![],
            test_governor(),
            None,
        )
        .await
        .unwrap();
    let restored = TimeseriesEngine::restore(storage.as_ref()).await.unwrap();
    assert_eq!(restored.row_count("metrics"), 2);
    assert_eq!(restored.catalog().len(), 1);
    assert_eq!(
        restored
            .aggregate_by_bucket("metrics", &TimeRange::new(0, 1000), 1000)
            .expect("native rows"),
        vec![(0, 2, 10.0, 2.5, 7.5)]
    );
}

#[test]
fn checkpoint_preserves_downsampling_wal_nonfinite_values_and_pending_accumulators() {
    let mut native = TimeseriesEngine::new();
    native.config.sync_resolution_ms = 1000;
    native.config.wal_enabled = true;
    for timestamp_ms in [100, 200, 1100] {
        native.ingest_metric(
            "metrics",
            "cpu",
            vec![],
            MetricSample {
                timestamp_ms,
                value: 3.5,
            },
        );
    }
    native.record_lsn("metrics", 42);
    let mut candidate = native.candidate().unwrap();
    assert!(candidate.contains_lsn("metrics", 42));
    assert_eq!(candidate.wal_seq(), native.wal_seq());
    assert_eq!(candidate.pending_wal_entries(0).len(), 3);
    candidate.ingest_metric(
        "metrics",
        "cpu",
        vec![],
        MetricSample {
            timestamp_ms: 2100,
            value: 8.0,
        },
    );
    assert_eq!(
        candidate
            .scan("metrics", &TimeRange::new(0, 3000))
            .expect("native rows")
            .iter()
            .map(|row| (row.0, row.1))
            .collect::<Vec<_>>(),
        vec![(500, 3.5), (1500, 3.5)]
    );
    native.config.sync_resolution_ms = 0;
    native.ingest_metric(
        "nonfinite",
        "cpu",
        vec![],
        MetricSample {
            timestamp_ms: 1,
            value: f64::NAN,
        },
    );
    assert!(
        native
            .candidate()
            .unwrap()
            .scan("nonfinite", &TimeRange::new(0, 2))
            .expect("native rows")[0]
            .1
            .is_nan()
    );
}

#[test]
fn checkpoint_preserves_continuous_aggregate_sketches_and_partition_metadata() {
    use nodedb_types::timeseries::{
        AggFunction, AggregateExpr, ContinuousAggregateDef, RefreshPolicy,
    };
    let mut native = TimeseriesEngine::new();
    std::sync::Arc::make_mut(&mut native.continuous_agg_mgr)
        .register(ContinuousAggregateDef {
            database_id: nodedb_types::DatabaseId::DEFAULT.as_u64(),
            name: "rollup".into(),
            source: "metrics".into(),
            bucket_interval: "1s".into(),
            bucket_interval_ms: 1000,
            group_by: vec![],
            aggregates: vec![
                AggFunction::CountDistinct,
                AggFunction::Percentile(0.5),
                AggFunction::TopK(2),
            ]
            .into_iter()
            .map(|function| AggregateExpr {
                function,
                source_column: "value".into(),
                output_column: "out".into(),
            })
            .collect(),
            refresh_policy: RefreshPolicy::OnFlush,
            retention_period_ms: 0,
            stale: false,
            incarnation: nodedb_types::Hlc::ZERO,
        })
        .unwrap();
    for value in [1.0, 2.0, 3.0] {
        native.ingest_metric(
            "metrics",
            "cpu",
            vec![],
            MetricSample {
                timestamp_ms: 100,
                value,
            },
        );
    }
    native.flush("metrics").unwrap();
    let candidate = native.candidate().unwrap();
    assert_eq!(candidate.partition_count("metrics"), 1);
    let expected = native.continuous_agg_mgr.query_all("rollup");
    let actual = candidate.continuous_agg_mgr.query_all("rollup");
    let definition = native.continuous_agg_mgr.get("rollup").unwrap();
    assert_eq!(actual.len(), expected.len());
    for ((expected, actual), expression) in expected[0]
        .accumulators
        .iter()
        .zip(&actual[0].accumulators)
        .zip(&definition.aggregates)
    {
        assert_eq!(
            actual.result(&expression.function).unwrap(),
            expected.result(&expression.function).unwrap()
        );
    }
}

#[tokio::test]
async fn native_flush_compaction_retention_and_wal_state_reopen_together() {
    let (storage, live, commits, _) = setup().await;
    let mut prepared = prepare(&live, &commits, 100).await;
    prepared.candidate.config.compaction_partition_threshold = 1;
    prepared.candidate.config.retention_period_ms = 1000;
    prepared.candidate.flush("metrics").unwrap();
    prepared.candidate.ingest_metric(
        "metrics",
        "cpu",
        vec![("host".into(), "a".into())],
        MetricSample {
            timestamp_ms: 200,
            value: 2.5,
        },
    );
    let expected_rows = prepared
        .candidate
        .scan("metrics", &TimeRange::new(0, 1000))
        .unwrap();
    let expected_buckets = prepared
        .candidate
        .aggregate_by_bucket("metrics", &TimeRange::new(0, 1000), 1000)
        .unwrap();
    prepared.candidate.flush("metrics").unwrap();
    assert_eq!(
        prepared
            .candidate
            .scan("metrics", &TimeRange::new(0, 1000))
            .unwrap(),
        expected_rows
    );
    assert_eq!(
        prepared
            .candidate
            .aggregate_by_bucket("metrics", &TimeRange::new(0, 1000), 1000)
            .unwrap(),
        expected_buckets
    );
    let result = prepared.candidate.compact_partitions("metrics").unwrap();
    assert_eq!(result.total_rows, 2);
    prepared.candidate.advance_wal_watermark(17);
    prepared
        .commit(
            Arc::clone(&storage),
            Arc::clone(&commits),
            vec![],
            test_governor(),
            None,
        )
        .await
        .unwrap();
    let restored = TimeseriesEngine::restore(storage.as_ref()).await.unwrap();
    assert_eq!(
        restored.scan("metrics", &TimeRange::new(0, 1000)).unwrap(),
        expected_rows
    );
    assert_eq!(
        restored
            .aggregate_by_bucket("metrics", &TimeRange::new(0, 1000), 1000)
            .unwrap(),
        expected_buckets
    );
    assert_eq!(restored.wal_watermark(), 17);
    assert_eq!(restored.partition_count("metrics"), 1);
    let partition = &restored.collections["metrics"].partitions[0];
    assert_eq!(
        TimeseriesEngine::decode_timestamps(&partition.ts_block),
        vec![100, 200]
    );
    assert_eq!(
        TimeseriesEngine::decode_values(&partition.val_block),
        vec![7.5, 2.5]
    );
    assert_eq!(
        TimeseriesEngine::decode_series_ids(&partition.series_block).len(),
        2
    );
    let mut prepared = PreparedTimeseriesMutation::prepare(Arc::clone(&live), &commits)
        .await
        .unwrap();
    assert_eq!(prepared.candidate.apply_retention(10_000).len(), 1);
    prepared
        .commit(
            Arc::clone(&storage),
            Arc::clone(&commits),
            vec![],
            test_governor(),
            None,
        )
        .await
        .unwrap();
    assert_eq!(
        TimeseriesEngine::restore(storage.as_ref())
            .await
            .unwrap()
            .partition_count("metrics"),
        0
    );
}
