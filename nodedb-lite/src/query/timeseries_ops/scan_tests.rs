use super::*;

#[test]
fn test_project_rows_identity() {
    let cols = vec!["a".to_string(), "b".to_string()];
    let rows = vec![vec![Value::Integer(1), Value::Integer(2)]];
    let (c, r) = project_rows(cols.clone(), rows.clone(), &[]);
    assert_eq!(c, cols);
    assert_eq!(r, rows);
}

#[test]
fn test_project_rows_subset() {
    let cols = vec![
        "ts".to_string(),
        "value".to_string(),
        "series_id".to_string(),
    ];
    let rows = vec![vec![
        Value::Integer(100),
        Value::Float(1.5),
        Value::Integer(0),
    ]];
    let (c, r) = project_rows(cols, rows, &["ts".to_string(), "value".to_string()]);
    assert_eq!(c, vec!["ts", "value"]);
    assert_eq!(r[0], vec![Value::Integer(100), Value::Float(1.5)]);
}

fn engine_with_samples() -> TimeseriesEngine {
    let mut engine = TimeseriesEngine::new();
    for (timestamp_ms, value) in [(1_000, 1.0), (1_500, 3.0), (3_200, 5.0)] {
        engine.ingest_metric(
            "m",
            "cpu",
            vec![("host".into(), "a".into())],
            nodedb_types::timeseries::MetricSample {
                timestamp_ms,
                value,
            },
        );
    }
    engine
}

fn pair(a: &str, b: &str) -> (String, String) {
    (a.to_string(), b.to_string())
}

fn bucketed(
    engine: &TimeseriesEngine,
    range: TimeRange,
    gap_fill: &str,
    aggregates: &[(String, String)],
    output_columns: &[(String, String)],
) -> Result<QueryResult, LiteError> {
    bucket_scan(
        engine,
        "m",
        &BucketScanParams {
            range,
            bucket_ms: 1_000,
            aggregates,
            gap_fill,
            projection: &[],
            limit: 0,
            output_columns,
        },
    )
}

/// Each group row carries the SELECT-list names in SELECT-list order.
/// Two names can read one aggregate, as Origin's encoder allows.
#[test]
fn bucketed_rows_carry_the_select_list_names() {
    let engine = engine_with_samples();
    let aggregates = [pair("avg", "cpu"), pair("count", "*")];
    let output = [
        pair("bucket", "b"),
        pair("count(*)", "n"),
        pair("avg(cpu)", "mean_cpu"),
        pair("avg(cpu)", "again"),
    ];
    let result = bucketed(
        &engine,
        TimeRange::new(i64::MIN, i64::MAX),
        "",
        &aggregates,
        &output,
    )
    .unwrap();
    assert_eq!(result.columns, vec!["b", "n", "mean_cpu", "again"]);
    assert_eq!(
        result.rows,
        vec![
            vec![
                Value::Integer(1_000),
                Value::Integer(2),
                Value::Float(2.0),
                Value::Float(2.0)
            ],
            vec![
                Value::Integer(3_000),
                Value::Integer(1),
                Value::Float(5.0),
                Value::Float(5.0)
            ],
        ]
    );
}

/// With no output columns each aggregate keeps Origin's canonical key.
#[test]
fn bucketed_rows_without_output_columns_keep_the_encoded_keys() {
    let engine = engine_with_samples();
    let result = bucketed(
        &engine,
        TimeRange::new(i64::MIN, i64::MAX),
        "",
        &[pair("max", "cpu")],
        &[],
    )
    .unwrap();
    assert_eq!(result.columns, vec!["bucket", "max(cpu)"]);
}

/// A requested gap fill emits every bucket of a bounded range.
#[test]
fn gap_fill_emits_the_empty_buckets_of_a_bounded_range() {
    let engine = engine_with_samples();
    let result = bucketed(
        &engine,
        TimeRange::new(1_000, 3_999),
        "null",
        &[pair("count", "*")],
        &[],
    )
    .unwrap();
    let buckets: Vec<Value> = result.rows.iter().map(|r| r[0].clone()).collect();
    assert_eq!(
        buckets,
        vec![
            Value::Integer(1_000),
            Value::Integer(2_000),
            Value::Integer(3_000)
        ]
    );
    assert_eq!(result.rows[1][1], Value::Null);

    let unbounded = bucketed(
        &engine,
        TimeRange::new(i64::MIN, i64::MAX),
        "null",
        &[pair("count", "*")],
        &[],
    );
    assert!(matches!(unbounded, Err(LiteError::Unsupported { .. })));
}

#[test]
fn an_unknown_aggregate_is_refused() {
    let engine = engine_with_samples();
    let result = bucketed(
        &engine,
        TimeRange::new(i64::MIN, i64::MAX),
        "",
        &[pair("count_distinct", "cpu")],
        &[],
    );
    assert!(matches!(result, Err(LiteError::Unsupported { .. })));
}
