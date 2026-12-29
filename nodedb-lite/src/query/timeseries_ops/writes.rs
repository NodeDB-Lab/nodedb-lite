// SPDX-License-Identifier: Apache-2.0
//! Ingest handler for the timeseries physical visitor.

use std::sync::Arc;

#[cfg(feature = "columnar")]
use nodedb_types::columnar::ColumnarProfile;
use nodedb_types::columnar::{ColumnDef, ColumnType};
use nodedb_types::datetime::NdbDateTime;
use nodedb_types::result::QueryResult;
#[cfg(test)]
use nodedb_types::timeseries::MetricSample;
use nodedb_types::value::Value;

use crate::engine::fts::coordinator::TextMutationPermit;
use crate::error::LiteError;
use crate::query::engine::LiteQueryEngine;
use crate::storage::engine::StorageEngine;

#[path = "payload.rs"]
mod payload;
use payload::decode_payload;
pub use payload::{ParsedSample, parse_ilp_for_test};
#[cfg(test)]
use payload::{parse_ilp, parse_msgpack, parse_structured};

/// Decode and commit native samples with their outbound entries.
pub async fn ingest<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    collection: &str,
    payload: &[u8],
    format: &str,
    wal_lsn: Option<u64>,
    surrogates: &[nodedb_types::Surrogate],
) -> Result<(QueryResult, Vec<ParsedSample>), LiteError> {
    // Native samples carry no surrogate.
    let _ = surrogates;
    ingest_with_options(
        engine,
        collection,
        payload,
        format,
        wal_lsn,
        None,
        crate::query::document_ops::unit::DocumentWriteOptions::local("INSERT"),
    )
    .await
}

/// Decode and commit native samples. Under `permit`, the commit holds the
/// caller's write admission until its batch resolves.
pub(crate) async fn ingest_with_options<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    collection: &str,
    payload: &[u8],
    format: &str,
    wal_lsn: Option<u64>,
    permit: Option<&TextMutationPermit>,
    options: crate::query::document_ops::unit::DocumentWriteOptions<'_>,
) -> Result<(QueryResult, Vec<ParsedSample>), LiteError> {
    engine
        .fts_state
        .commits
        .check_writable("timeseries_ingest")?;
    let policy = crate::query::document_ops::policy::DocumentWritePolicy::compile(
        collection,
        options.write_check,
    )?;
    let time_key = declared_time_key(engine, collection)?;
    let samples = decode_payload(payload, format, time_key.as_deref())?;
    use crate::engine::timeseries::engine::prepared::PreparedTimeseriesMutation;
    let mut prepared = PreparedTimeseriesMutation::prepare(
        Arc::clone(&engine.timeseries),
        &engine.fts_state.commits,
    )
    .await?;
    #[cfg(feature = "columnar")]
    let schema = engine.columnar.schema(collection)?;
    #[cfg(not(feature = "columnar"))]
    let schema: Option<nodedb_types::columnar::ColumnarSchema> = None;
    let (columns, rows): (Vec<String>, Vec<Vec<Value>>) = match schema {
        Some(schema) => (
            schema
                .columns
                .iter()
                .map(|column| column.name.clone())
                .collect(),
            samples_to_rows(&samples, &schema.columns, time_key.as_deref())?,
        ),
        None => (
            vec!["ts".into(), "value".into(), "metric".into(), "tags".into()],
            samples
                .iter()
                .map(|(metric, tags, sample)| {
                    vec![
                        Value::Integer(sample.timestamp_ms),
                        Value::Float(sample.value),
                        Value::String(metric.clone()),
                        Value::Object(
                            tags.iter()
                                .map(|(key, value)| (key.clone(), Value::String(value.clone())))
                                .collect(),
                        ),
                    ]
                })
                .collect(),
        ),
    };
    let images = rows
        .iter()
        .map(|row| Value::Object(columns.iter().cloned().zip(row.iter().cloned()).collect()))
        .collect::<Vec<_>>();
    let crs = engine.crs_context();
    if wal_lsn.is_some_and(|lsn| prepared.candidate.contains_lsn(collection, lsn)) {
        let result = crate::query::document_ops::returning::prepare_result_ordered(
            engine,
            &[],
            options,
            0,
            &crs,
            &columns,
        )?;
        return Ok((result, Vec::new()));
    }
    for image in &images {
        policy.admit(image, &crs)?;
    }
    let result = crate::query::document_ops::returning::prepare_result_ordered(
        engine,
        &images,
        options,
        samples.len() as u64,
        &crs,
        &columns,
    )?;
    for (metric, tags, sample) in &samples {
        prepared
            .candidate
            .ingest_metric(collection, metric, tags.clone(), *sample);
    }
    if let Some(lsn) = wal_lsn {
        prepared.candidate.record_lsn(collection, lsn);
    }
    #[cfg(not(target_arch = "wasm32"))]
    let mut queues = Vec::new();
    #[cfg(not(target_arch = "wasm32"))]
    if let Some(outbound) = &engine.timeseries_outbound
        && !rows.is_empty()
    {
        queues.push(outbound.prepare_rows(collection, columns, rows).await?);
    }
    prepared
        .commit(
            Arc::clone(&engine.storage),
            Arc::clone(&engine.fts_state.commits),
            #[cfg(not(target_arch = "wasm32"))]
            queues,
            Arc::clone(&engine.governor),
            permit,
        )
        .await?;
    Ok((result, samples))
}

/// The `TIME_KEY` a timeseries-profile collection declares. `None` for a
/// collection without a columnar schema or with a non-timeseries profile.
pub fn declared_time_key<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    collection: &str,
) -> Result<Option<String>, LiteError> {
    #[cfg(feature = "columnar")]
    {
        Ok(match engine.columnar.profile(collection)? {
            Some(ColumnarProfile::Timeseries { time_key, .. }) => Some(time_key),
            Some(ColumnarProfile::Plain | ColumnarProfile::Spatial { .. }) | None => None,
        })
    }
    #[cfg(not(feature = "columnar"))]
    {
        let _ = (engine, collection);
        Ok(None)
    }
}

/// Is `column` the time column of the row being ingested? Matches only the
/// declared `TIME_KEY` when DDL exists; falls back to conventional names
/// (`ts`/`timestamp`/`time`/`timestamp_ms`) for a collection with no DDL
/// behind it.
fn is_time_column(column: &str, declared: Option<&str>) -> bool {
    match declared {
        Some(time_key) => column.eq_ignore_ascii_case(time_key),
        None => {
            column.eq_ignore_ascii_case("ts")
                || column.eq_ignore_ascii_case("timestamp")
                || column.eq_ignore_ascii_case("time")
                || column.eq_ignore_ascii_case("timestamp_ms")
        }
    }
}

/// The millisecond timestamp a time-column cell denotes: `None` when the cell
/// is NULL (the ingest clock stamps the row), an error naming the column when
/// the cell holds a value no timestamp can be read from.
///
/// Accepts the shapes Origin's Data Plane accepts: a typed instant of either
/// kind, an integer or float millisecond count, and ISO-8601 / RFC 3339 text.
fn time_cell_millis(cell: &Value, column: &str) -> Result<Option<i64>, LiteError> {
    let refused = |literal: String| LiteError::BadRequest {
        detail: format!("timeseries ingest: {column}={literal} is not a timestamp"),
    };
    match cell {
        Value::Null => Ok(None),
        Value::Integer(ms) => Ok(Some(*ms)),
        Value::Float(f) => {
            let whole = f.trunc();
            if !whole.is_finite() || whole < i64::MIN as f64 || whole >= i64::MAX as f64 {
                return Err(refused(f.to_string()));
            }
            Ok(Some(whole as i64))
        }
        Value::NaiveDateTime(at) | Value::DateTime(at) => Ok(Some(at.unix_millis())),
        Value::String(s) => NdbDateTime::parse(s)
            .map(|at| Some(at.unix_millis()))
            .ok_or_else(|| refused(format!("\"{s}\""))),
        Value::Bool(b) => Err(refused(b.to_string())),
        Value::Decimal(d) => Err(refused(d.to_string())),
        Value::Uuid(id) | Value::Ulid(id) => Err(refused(id.clone())),
        Value::Bytes(_) => Err(refused("a byte string".into())),
        Value::Array(_) | Value::Set(_) => Err(refused("an array".into())),
        Value::Object(_) => Err(refused("an object".into())),
        Value::Geometry(_) => Err(refused("a geometry".into())),
        Value::Duration(_) => Err(refused("a duration".into())),
        Value::Regex(_) => Err(refused("a regex".into())),
        Value::Range { .. } => Err(refused("a range".into())),
        Value::Record { .. } => Err(refused("a record reference".into())),
        Value::ArrayCell(_) => Err(refused("an array cell".into())),
        Value::Vector(_) => Err(refused("a vector".into())),
        other => Err(refused(format!("{other:?}"))),
    }
}

/// Convert decoded `ParsedSample`s to schema-ordered rows.
///
/// The declared time column (`time_key`, else a conventional name) receives
/// the sample timestamp typed by its column kind: a `TIMESTAMP` column holds
/// `Value::NaiveDateTime`, a `TIMESTAMPTZ` column `Value::DateTime`, any
/// other kind the millisecond count. Columns named `value`/`val`/`v` receive
/// the numeric value. Metric and tag columns retain their decoded values.
pub fn samples_to_rows(
    samples: &[ParsedSample],
    columns: &[ColumnDef],
    time_key: Option<&str>,
) -> Result<Vec<Vec<Value>>, LiteError> {
    samples
        .iter()
        .map(|(metric, tags, sample)| {
            columns
                .iter()
                .map(|col| {
                    if is_time_column(&col.name, time_key) {
                        return typed_time_value(sample.timestamp_ms, &col.column_type);
                    }
                    Ok(match col.name.to_ascii_lowercase().as_str() {
                        "value" | "val" | "v" => Value::Float(sample.value),
                        "metric" | "metric_name" => Value::String(metric.clone()),
                        _ => tags
                            .iter()
                            .find(|(name, _)| name.eq_ignore_ascii_case(&col.name))
                            .map(|(_, value)| Value::String(value.clone()))
                            .unwrap_or(Value::Null),
                    })
                })
                .collect()
        })
        .collect()
}

/// The stored form of a millisecond timestamp under a column of `col_type`.
fn typed_time_value(timestamp_ms: i64, col_type: &ColumnType) -> Result<Value, LiteError> {
    let instant = || {
        NdbDateTime::from_millis(timestamp_ms).map_err(|e| LiteError::BadRequest {
            detail: format!("timeseries ingest: {e}"),
        })
    };
    match col_type {
        ColumnType::Timestamp => instant().map(Value::NaiveDateTime),
        ColumnType::Timestamptz => instant().map(Value::DateTime),
        ColumnType::Int64
        | ColumnType::Float64
        | ColumnType::String
        | ColumnType::Bool
        | ColumnType::Bytes
        | ColumnType::SystemTimestamp
        | ColumnType::Decimal { .. }
        | ColumnType::Geometry
        | ColumnType::Vector(_)
        | ColumnType::SparseVector
        | ColumnType::Uuid
        | ColumnType::Json
        | ColumnType::Ulid
        | ColumnType::Duration
        | ColumnType::Array => Ok(Value::Integer(timestamp_ms)),
        other => Err(LiteError::Unsupported {
            detail: format!("column type {other} has no timeseries time-key form in Lite"),
        }),
    }
}

#[cfg(test)]
#[path = "writes_tests.rs"]
mod tests;
