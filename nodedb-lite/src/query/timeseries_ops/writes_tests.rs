use super::*;

#[test]
fn ilp_round_trip_basic() {
    let ilp = b"cpu,host=server01 usage=0.75 1700000000000000000\n";
    let samples = parse_ilp(ilp).expect("parse ILP");
    assert_eq!(samples.len(), 1);
    let (metric, tags, sample) = &samples[0];
    assert_eq!(metric, "cpu");
    assert_eq!(tags[0], ("host".to_string(), "server01".to_string()));
    assert!((sample.value - 0.75_f64).abs() < 1e-9);
    // 1700000000000000000 ns / 1_000_000 = 1_700_000_000_000 ms
    assert_eq!(sample.timestamp_ms, 1_700_000_000_000);
}

#[test]
fn ilp_multiple_lines() {
    let ilp = b"mem,host=a free=1024i 1000000000\nmem,host=b free=2048i 2000000000\n";
    let samples = parse_ilp(ilp).expect("parse ILP multi-line");
    assert_eq!(samples.len(), 2);
}

#[test]
fn ilp_skips_comments() {
    let ilp = b"# comment\ncpu usage=1.0 1000000000\n";
    let samples = parse_ilp(ilp).expect("ILP with comment");
    assert_eq!(samples.len(), 1);
}

#[test]
fn msgpack_round_trip() {
    use std::collections::HashMap;
    let mut obj: HashMap<String, Value> = HashMap::new();
    obj.insert("metric".into(), Value::String("temperature".into()));
    obj.insert("value".into(), Value::Float(22.5));
    obj.insert("timestamp_ms".into(), Value::Integer(1_700_000_000_000));
    let bytes = zerompk::to_msgpack_vec(&Value::Object(obj)).expect("encode");
    let samples = parse_msgpack(&bytes, None).expect("parse msgpack");
    assert_eq!(samples.len(), 1);
    let (metric, _, sample) = &samples[0];
    assert_eq!(metric, "temperature");
    assert!((sample.value - 22.5).abs() < 1e-9);
    assert_eq!(sample.timestamp_ms, 1_700_000_000_000);
}

#[test]
fn structured_flat_metric_samples() {
    let samples = vec![
        MetricSample {
            timestamp_ms: 1000,
            value: 1.0,
        },
        MetricSample {
            timestamp_ms: 2000,
            value: 2.0,
        },
    ];
    // structured format falls back to JSON decode of Vec<MetricSample>.
    let bytes = sonic_rs::to_vec(&samples).expect("encode");
    let parsed = parse_structured(&bytes, None).expect("parse structured");
    assert_eq!(parsed.len(), 2);
    assert!((parsed[0].2.value - 1.0).abs() < 1e-9);
    assert!((parsed[1].2.value - 2.0).abs() < 1e-9);
}

/// `2024-01-01T00:00:00Z` in epoch milliseconds.
const NEW_YEAR_MS: i64 = 1_704_067_200_000;

fn sample_row(time_col: &str, cell: Value) -> Vec<u8> {
    use std::collections::HashMap;
    let mut obj: HashMap<String, Value> = HashMap::new();
    obj.insert(time_col.into(), cell);
    obj.insert("value".into(), Value::Float(1.0));
    zerompk::to_msgpack_vec(&Value::Object(obj)).expect("encode")
}

/// A typed instant, an integer, or ISO-8601 text under the declared time
/// key all give the same millisecond timestamp.
#[test]
fn declared_time_key_reads_every_instant_shape() {
    let at = NdbDateTime::from_millis(NEW_YEAR_MS).expect("instant");
    for cell in [
        Value::NaiveDateTime(at),
        Value::DateTime(at),
        Value::Integer(NEW_YEAR_MS),
        Value::Float(NEW_YEAR_MS as f64 + 0.5),
        Value::String("2024-01-01 00:00:00".into()),
        Value::String("2024-01-01T00:00:00Z".into()),
    ] {
        let samples =
            parse_msgpack(&sample_row("time", cell.clone()), Some("time")).expect("parse msgpack");
        assert_eq!(samples[0].2.timestamp_ms, NEW_YEAR_MS, "cell {cell:?}");
    }
}

/// With DDL, only the declared time key is the time column: a `ts` cell
/// under a `captured_at` key is a plain field and the clock stamps the row.
#[test]
fn declared_time_key_overrides_conventional_names() {
    let before = crate::runtime::now_millis_i64();
    let samples = parse_msgpack(
        &sample_row("ts", Value::Integer(NEW_YEAR_MS)),
        Some("captured_at"),
    )
    .expect("parse msgpack");
    assert!(samples[0].2.timestamp_ms >= before);
}

/// Without DDL the conventional names resolve, case-insensitively.
#[test]
fn conventional_time_names_resolve_without_ddl() {
    for name in ["time", "Timestamp", "TS", "timestamp_ms"] {
        let samples = parse_msgpack(&sample_row(name, Value::Integer(NEW_YEAR_MS)), None)
            .expect("parse msgpack");
        assert_eq!(samples[0].2.timestamp_ms, NEW_YEAR_MS, "name {name}");
    }
}

/// A time cell no timestamp can be read from is an error naming the
/// column, never a row stamped with the clock.
#[test]
fn unreadable_time_cell_is_refused() {
    for cell in [Value::String("not a date".into()), Value::Bool(true)] {
        let err = parse_msgpack(&sample_row("time", cell), Some("time")).expect_err("refused");
        assert!(
            matches!(&err, LiteError::BadRequest { detail } if detail.contains("time=")),
            "{err:?}"
        );
    }
}

/// Rows for outbound sync carry the timestamp typed by the time column's
/// declared kind.
#[test]
fn samples_to_rows_types_the_time_column() {
    let samples = vec![(
        "value".to_string(),
        Vec::new(),
        MetricSample {
            timestamp_ms: NEW_YEAR_MS,
            value: 2.5,
        },
    )];
    let at = NdbDateTime::from_millis(NEW_YEAR_MS).expect("instant");
    let columns = vec![
        ColumnDef::required("time", ColumnType::Timestamp),
        ColumnDef::nullable("host", ColumnType::String),
        ColumnDef::nullable("value", ColumnType::Float64),
    ];
    let rows = samples_to_rows(&samples, &columns, Some("time")).expect("rows");
    assert_eq!(
        rows,
        vec![vec![
            Value::NaiveDateTime(at),
            Value::Null,
            Value::Float(2.5)
        ]]
    );

    let tz_columns = vec![ColumnDef::required("at", ColumnType::Timestamptz)];
    let rows = samples_to_rows(&samples, &tz_columns, Some("at")).expect("rows");
    assert_eq!(rows, vec![vec![Value::DateTime(at)]]);

    let int_columns = vec![ColumnDef::required("ts", ColumnType::Int64)];
    let rows = samples_to_rows(&samples, &int_columns, None).expect("rows");
    assert_eq!(rows, vec![vec![Value::Integer(NEW_YEAR_MS)]]);
}

#[cfg(not(target_arch = "wasm32"))]
#[tokio::test]
async fn native_ingest_persists_samples_and_deduplicates_lsn_per_database() {
    use crate::engine::timeseries::engine::TimeseriesEngine;
    use crate::query::engine::test_engine;
    use nodedb_types::timeseries::TimeRange;
    let mut engine = test_engine().await;
    let outbound = Arc::new(
        crate::sync::TimeseriesOutbound::open(Arc::clone(&engine.storage))
            .await
            .unwrap(),
    );
    engine.set_timeseries_outbound(Arc::clone(&outbound));
    let payload = b"cpu,host=a usage=7.5 100000000";
    assert_eq!(
        ingest(&engine, "metrics", payload, "ilp", Some(42), &[])
            .await
            .unwrap()
            .0
            .rows_affected,
        1
    );
    let restored = TimeseriesEngine::restore(engine.storage.as_ref())
        .await
        .unwrap();
    *engine.timeseries.lock().unwrap() = restored;
    assert_eq!(
        ingest(&engine, "metrics", payload, "ilp", Some(42), &[])
            .await
            .unwrap()
            .0
            .rows_affected,
        0
    );
    let rows = engine
        .timeseries
        .lock()
        .unwrap()
        .scan("metrics", &TimeRange::new(0, 1000))
        .expect("native rows");
    assert_eq!(rows.len(), 1);
    assert_eq!((rows[0].0, rows[0].1), (100, 7.5));
    let queued = outbound.drain_batch(10).await.unwrap();
    assert_eq!(queued.len(), 1);
    assert_eq!(queued[0].1.rows[0][2], Value::String("cpu".into()));
    assert_eq!(
        queued[0].1.rows[0][3],
        Value::Object(std::collections::HashMap::from([(
            "host".into(),
            Value::String("a".into())
        )]))
    );
    let other = test_engine().await;
    assert_eq!(
        ingest(&other, "metrics", payload, "ilp", Some(42), &[])
            .await
            .unwrap()
            .0
            .rows_affected,
        1
    );
}

#[tokio::test]
async fn source_ingest_persists_samples_and_lsn_without_outbound_capture() {
    use crate::engine::timeseries::engine::TimeseriesEngine;
    use crate::query::engine::test_engine;
    use nodedb_types::timeseries::TimeRange;
    let engine = test_engine().await;
    let payload = b"cpu,host=a usage=7.5 100000000";
    assert_eq!(
        ingest(&engine, "metrics", payload, "ilp", Some(42), &[])
            .await
            .unwrap()
            .0
            .rows_affected,
        1
    );
    let restored = TimeseriesEngine::restore(engine.storage.as_ref())
        .await
        .unwrap();
    assert_eq!(
        restored
            .scan("metrics", &TimeRange::new(0, 1000))
            .unwrap()
            .len(),
        1
    );
    *engine.timeseries.lock().unwrap() = restored;
    assert_eq!(
        ingest(&engine, "metrics", payload, "ilp", Some(42), &[])
            .await
            .unwrap()
            .0
            .rows_affected,
        0
    );
}

#[tokio::test]
async fn native_returning_exposes_normalized_samples_before_commit() {
    use crate::query::document_ops::unit::DocumentWriteOptions;
    use nodedb_physical::physical_plan::document::{ReturningColumns, ReturningSpec};
    let engine = crate::query::engine::test_engine().await;
    let returning = ReturningSpec {
        columns: ReturningColumns::Star,
        precommit: None,
    };
    let options = DocumentWriteOptions {
        returning: Some(&returning),
        ..DocumentWriteOptions::local("INSERT")
    };
    let (result, _) = ingest_with_options(
        &engine,
        "metrics",
        b"cpu,host=a usage=7.5 100000000",
        "ilp",
        Some(42),
        None,
        options,
    )
    .await
    .expect("ingest");
    assert_eq!(result.columns, ["ts", "value", "metric", "tags"]);
    assert_eq!(result.rows[0][0], Value::Integer(100));
    assert_eq!(result.rows[0][1], Value::Float(7.5));
    let (replayed, _) = ingest_with_options(
        &engine,
        "metrics",
        b"cpu usage=9 100000000",
        "ilp",
        Some(42),
        None,
        options,
    )
    .await
    .expect("replay");
    assert_eq!(replayed.columns, result.columns);
    assert!(replayed.rows.is_empty());
    assert_eq!(replayed.rows_affected, 0);
}

#[tokio::test]
async fn native_returning_expression_errors_keep_samples_and_lsn_private() {
    use crate::query::document_ops::unit::DocumentWriteOptions;
    use nodedb_physical::physical_plan::document::{
        ReturningColumns, ReturningItem, ReturningSpec,
    };
    use nodedb_types::timeseries::TimeRange;
    let engine = crate::query::engine::test_engine().await;
    let returning = ReturningSpec {
        columns: ReturningColumns::Named(vec![ReturningItem::Computed {
            expression: vec![0xc1],
            name: "computed".into(),
        }]),
        precommit: None,
    };
    let error = ingest_with_options(
        &engine,
        "metrics",
        b"cpu usage=7.5 100000000",
        "ilp",
        Some(42),
        None,
        DocumentWriteOptions {
            returning: Some(&returning),
            ..DocumentWriteOptions::local("INSERT")
        },
    )
    .await
    .expect_err("expression");
    assert!(matches!(error, LiteError::Serialization { .. }));
    let state = engine.timeseries.lock().expect("state");
    assert!(!state.contains_lsn("metrics", 42));
    assert!(
        state
            .scan("metrics", &TimeRange::new(0, 1000))
            .expect("samples")
            .is_empty()
    );
}
