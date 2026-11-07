// SPDX-License-Identifier: Apache-2.0
//! Scan handler for the timeseries physical visitor.

use std::collections::BTreeMap;

use nodedb_query::agg_key::canonical_agg_key;
use nodedb_sql::types::TIMESERIES_BUCKET_KEY;
use nodedb_types::result::QueryResult;
use nodedb_types::timeseries::TimeRange;
use nodedb_types::value::Value;

use crate::error::LiteError;
use crate::query::engine::LiteQueryEngine;
use crate::storage::engine::StorageEngine;

use crate::engine::timeseries::engine::TimeseriesEngine;

/// Parameters forwarded from `TimeseriesOp::Scan`.
///
/// The Lite engine stores `(ts, value, series_id)` per sample. The adapter
/// refuses every plan field it cannot apply before it builds these.
pub struct ScanParams {
    pub time_range: (i64, i64),
    pub projection: Vec<String>,
    pub limit: usize,
    pub bucket_interval_ms: i64,
    pub aggregates: Vec<(String, String)>,
    pub gap_fill: String,
    /// `(encoded key, output name)` of each output column of a bucketed
    /// scan, in SELECT-list order. Empty keeps every encoded key.
    pub output_columns: Vec<(String, String)>,
}

/// Execute a timeseries scan, optionally bucketed and gap-filled.
pub fn scan<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    collection: &str,
    params: ScanParams,
) -> Result<QueryResult, LiteError> {
    let ScanParams {
        time_range,
        projection,
        limit,
        bucket_interval_ms,
        aggregates,
        gap_fill,
        output_columns,
    } = params;

    reject_unsupported_gap_fill(&gap_fill)?;

    let range = TimeRange::new(time_range.0, time_range.1);

    let ts_engine = engine
        .timeseries
        .lock()
        .map_err(|_| LiteError::LockPoisoned)?;

    if bucket_interval_ms > 0 {
        bucket_scan(
            &ts_engine,
            collection,
            &BucketScanParams {
                range,
                bucket_ms: bucket_interval_ms,
                aggregates: &aggregates,
                gap_fill: &gap_fill,
                projection: &projection,
                limit,
                output_columns: &output_columns,
            },
        )
    } else if aggregates.is_empty() {
        // Raw samples: (timestamp_ms, value, series_id).
        raw_scan(ts_engine.scan(collection, &range), &projection, limit)
    } else {
        Err(LiteError::Unsupported {
            detail: format!(
                "an aggregate over '{collection}' with no time bucket is not supported on the \
                 timeseries engine in Lite; group by time_bucket(...)"
            ),
        })
    }
}

// ── Bucketed scan ─────────────────────────────────────────────────────────────

/// Parameters of a bucketed scan.
pub struct BucketScanParams<'a> {
    pub range: TimeRange,
    pub bucket_ms: i64,
    pub aggregates: &'a [(String, String)],
    pub gap_fill: &'a str,
    pub projection: &'a [String],
    pub limit: usize,
    pub output_columns: &'a [(String, String)],
}

/// A gap-fill strategy Lite implements.
enum GapFill {
    /// No gap fill: only buckets that hold samples are emitted.
    Off,
    Null,
    Prev,
    Literal(f64),
}

fn parse_gap_fill(gap_fill: &str) -> Result<GapFill, LiteError> {
    match gap_fill {
        "" | "none" => Ok(GapFill::Off),
        "null" => Ok(GapFill::Null),
        "prev" => Ok(GapFill::Prev),
        "linear" | "next" => Err(LiteError::Unsupported {
            detail: format!(
                "gap_fill = '{gap_fill}' is not supported on the timeseries engine in Lite; \
                 use 'prev', 'null', or a numeric literal"
            ),
        }),
        literal => match literal.parse::<f64>() {
            Ok(v) if v.is_finite() => Ok(GapFill::Literal(v)),
            _ => Err(LiteError::Unsupported {
                detail: format!(
                    "gap_fill = '{gap_fill}' is not a known strategy on the timeseries \
                     engine in Lite; use 'prev', 'null', or a numeric literal"
                ),
            }),
        },
    }
}

/// Refuse a gap-fill strategy Lite cannot apply.
///
/// Accepts `""`, `"null"`, `"none"`, `"prev"`, and a finite numeric literal.
pub fn reject_unsupported_gap_fill(gap_fill: &str) -> Result<(), LiteError> {
    parse_gap_fill(gap_fill).map(|_| ())
}

/// Aggregate the samples of `collection` into buckets and fill empty buckets.
pub fn bucket_scan(
    ts_engine: &TimeseriesEngine,
    collection: &str,
    params: &BucketScanParams<'_>,
) -> Result<QueryResult, LiteError> {
    let BucketScanParams {
        range,
        bucket_ms,
        aggregates,
        gap_fill,
        projection,
        limit,
        output_columns,
    } = *params;
    let gap_fill = parse_gap_fill(gap_fill)?;
    // aggregate_by_bucket returns (bucket_start, count, sum, min, max).
    let buckets = ts_engine.aggregate_by_bucket(collection, &range, bucket_ms);

    // Build a map for gap-fill lookups.
    let bucket_map: BTreeMap<i64, (u64, f64, f64, f64)> = buckets
        .iter()
        .map(|(ts, cnt, sum, min, max)| (*ts, (*cnt, *sum, *min, *max)))
        .collect();

    let expected = expected_buckets(&bucket_map, range, bucket_ms, &gap_fill)?;

    // Each aggregate is encoded under its canonical key, as Origin encodes it.
    let mut columns: Vec<String> = vec![TIMESERIES_BUCKET_KEY.into()];
    columns.extend(
        aggregates
            .iter()
            .map(|(op, field)| canonical_agg_key(op, field)),
    );

    // Carry-forward state for "prev" gap-fill.
    let mut prev_row: Option<Vec<Value>> = None;

    let mut rows: Vec<Vec<Value>> = Vec::new();

    for bucket_start in &expected {
        let row_vals = if let Some(&(cnt, sum, min, max)) = bucket_map.get(bucket_start) {
            let mut r = vec![Value::Integer(*bucket_start)];
            for (op, _) in aggregates {
                r.push(aggregate_value(op, cnt, sum, min, max)?);
            }
            r
        } else {
            // Gap bucket — apply gap-fill strategy.
            let gap_vals: Vec<Value> = match &gap_fill {
                GapFill::Off | GapFill::Null => aggregates.iter().map(|_| Value::Null).collect(),
                GapFill::Prev => {
                    if let Some(prev) = &prev_row {
                        prev[1..].to_vec()
                    } else {
                        aggregates.iter().map(|_| Value::Null).collect()
                    }
                }
                GapFill::Literal(v) => aggregates.iter().map(|_| Value::Float(*v)).collect(),
            };
            let mut r = vec![Value::Integer(*bucket_start)];
            r.extend(gap_vals);
            r
        };

        prev_row = Some(row_vals.clone());
        rows.push(row_vals);

        if limit > 0 && rows.len() >= limit {
            break;
        }
    }

    // The SELECT-list output names apply last, as Origin applies them. A
    // scan with no output columns keeps the projection of encoded keys.
    let (final_columns, final_rows) = if !output_columns.is_empty() {
        select_output_columns(&columns, rows, output_columns)
    } else if projection.is_empty() {
        (columns, rows)
    } else {
        project_rows(columns, rows, projection)
    };

    Ok(QueryResult {
        columns: final_columns,
        rows: final_rows,
        rows_affected: 0,
        command: None,
    })
}

/// The bucket starts a bucketed scan emits, ascending.
///
/// With gap fill off, these are the buckets that hold samples. With gap
/// fill on, every bucket of `range` is emitted, so the range must be bounded.
fn expected_buckets(
    bucket_map: &BTreeMap<i64, (u64, f64, f64, f64)>,
    range: TimeRange,
    bucket_ms: i64,
    gap_fill: &GapFill,
) -> Result<Vec<i64>, LiteError> {
    if matches!(gap_fill, GapFill::Off) {
        return Ok(bucket_map.keys().copied().collect());
    }
    if range.start_ms == i64::MIN || range.end_ms == i64::MAX {
        return Err(LiteError::Unsupported {
            detail: "gap fill over an unbounded time range is not supported on the \
                     timeseries engine in Lite; bound the time key on both sides"
                .into(),
        });
    }
    let first_bucket = range.start_ms - range.start_ms.rem_euclid(bucket_ms);
    let last_bucket = range.end_ms - range.end_ms.rem_euclid(bucket_ms);
    let mut expected: Vec<i64> = Vec::new();
    let mut b = first_bucket;
    while b <= last_bucket {
        expected.push(b);
        b = match b.checked_add(bucket_ms) {
            Some(next) => next,
            None => break,
        };
    }
    Ok(expected)
}

/// The value aggregate `op` takes over one bucket's samples.
fn aggregate_value(op: &str, cnt: u64, sum: f64, min: f64, max: f64) -> Result<Value, LiteError> {
    Ok(match op {
        "count" => Value::Integer(cnt as i64),
        "sum" => Value::Float(sum),
        "min" => Value::Float(min),
        "max" => Value::Float(max),
        "avg" | "mean" if cnt > 0 => Value::Float(sum / cnt as f64),
        "avg" | "mean" => Value::Null,
        other => {
            return Err(LiteError::Unsupported {
                detail: format!(
                    "aggregate '{other}' is not supported on the timeseries engine in Lite; \
                     use count, sum, min, max, or avg"
                ),
            });
        }
    })
}

/// `result` as exactly the columns `output_columns` names, in that order. An
/// empty `output_columns` returns `result` unchanged.
pub fn select_output(result: QueryResult, output_columns: &[(String, String)]) -> QueryResult {
    if output_columns.is_empty() {
        return result;
    }
    let (columns, rows) = select_output_columns(&result.columns, result.rows, output_columns);
    QueryResult {
        columns,
        rows,
        ..result
    }
}

/// `rows` as exactly the columns `output_columns` names, in that order.
///
/// Each output column takes the value under its encoded key, or NULL when
/// `columns` holds no such key. Two output columns can read one key.
fn select_output_columns(
    columns: &[String],
    rows: Vec<Vec<Value>>,
    output_columns: &[(String, String)],
) -> (Vec<String>, Vec<Vec<Value>>) {
    let sources: Vec<Option<usize>> = output_columns
        .iter()
        .map(|(key, _)| columns.iter().position(|c| c == key))
        .collect();
    let names = output_columns
        .iter()
        .map(|(_, name)| name.clone())
        .collect();
    let rows = rows
        .into_iter()
        .map(|row| {
            sources
                .iter()
                .map(|source| {
                    source
                        .and_then(|i| row.get(i).cloned())
                        .unwrap_or(Value::Null)
                })
                .collect()
        })
        .collect();
    (names, rows)
}

// ── Raw scan ──────────────────────────────────────────────────────────────────

fn raw_scan(
    raw: Vec<(i64, f64, nodedb_types::timeseries::SeriesId)>,
    projection: &[String],
    limit: usize,
) -> Result<QueryResult, LiteError> {
    let columns = vec![
        "ts".to_string(),
        "value".to_string(),
        "series_id".to_string(),
    ];

    let cap = if limit > 0 {
        raw.len().min(limit)
    } else {
        raw.len()
    };

    let rows: Vec<Vec<Value>> = raw
        .into_iter()
        .take(cap)
        .map(|(ts, val, sid)| {
            vec![
                Value::Integer(ts),
                Value::Float(val),
                Value::Integer(sid as i64),
            ]
        })
        .collect();

    let (final_columns, final_rows) = if projection.is_empty() {
        (columns, rows)
    } else {
        project_rows(columns, rows, projection)
    };

    Ok(QueryResult {
        columns: final_columns,
        rows: final_rows,
        rows_affected: 0,
        command: None,
    })
}

// ── Projection helper ─────────────────────────────────────────────────────────

fn project_rows(
    columns: Vec<String>,
    rows: Vec<Vec<Value>>,
    projection: &[String],
) -> (Vec<String>, Vec<Vec<Value>>) {
    let indices: Vec<usize> = projection
        .iter()
        .filter_map(|p| columns.iter().position(|c| c == p))
        .collect();

    if indices.is_empty() {
        return (columns, rows);
    }

    let new_cols: Vec<String> = indices.iter().map(|&i| columns[i].clone()).collect();
    let new_rows: Vec<Vec<Value>> = rows
        .into_iter()
        .map(|row| indices.iter().map(|&i| row[i].clone()).collect())
        .collect();

    (new_cols, new_rows)
}

#[cfg(test)]
mod tests {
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
}
