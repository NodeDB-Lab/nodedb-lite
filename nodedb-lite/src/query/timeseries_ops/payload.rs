//! Native sample payload decoding.

use super::{is_time_column, time_cell_millis};
use crate::error::LiteError;
use nodedb_types::{timeseries::MetricSample, value::Value};

// ── Payload decoders ──────────────────────────────────────────────────────────

/// Decoded sample ready for `ingest_metric`.
pub type ParsedSample = (String, Vec<(String, String)>, MetricSample);

pub(super) fn decode_payload(
    payload: &[u8],
    format: &str,
    time_key: Option<&str>,
) -> Result<Vec<ParsedSample>, LiteError> {
    match format {
        "ilp" => parse_ilp(payload),
        "msgpack" => parse_msgpack(payload, time_key),
        "samples" | "structured" => parse_structured(payload, time_key),
        other => Err(LiteError::BadRequest {
            detail: format!(
                "unknown timeseries ingest format '{other}'; expected ilp/msgpack/samples"
            ),
        }),
    }
}

/// Test-only re-export of the ILP parser so integration tests can verify
/// round-trip correctness without going through the full ingest stack.
/// Expose the ILP parser for integration tests.
pub fn parse_ilp_for_test(payload: &[u8]) -> Result<Vec<ParsedSample>, LiteError> {
    parse_ilp(payload)
}

// ── ILP parser ────────────────────────────────────────────────────────────────

/// Minimal InfluxDB Line Protocol parser for timeseries ingest.
///
/// Grammar: `measurement[,tag=val]* field=val[,field=val]* [timestamp_ns]`
///
/// - Each line produces one sample.
/// - The first numeric field found is used as `value`.
/// - The trailing integer (if present) is the timestamp in nanoseconds;
///   we convert to milliseconds by dividing by 1_000_000.
/// - Tags become the `tags` vector.
/// - `measurement` is the metric name.
pub(super) fn parse_ilp(payload: &[u8]) -> Result<Vec<ParsedSample>, LiteError> {
    let text = std::str::from_utf8(payload).map_err(|e| LiteError::Serialization {
        detail: format!("ILP payload is not valid UTF-8: {e}"),
    })?;

    let mut out: Vec<ParsedSample> = Vec::new();

    for raw_line in text.lines() {
        let line = raw_line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }

        // Split into key_part and rest on first unescaped space.
        let (key_part, rest) = split_ilp_space(line).ok_or_else(|| LiteError::Serialization {
            detail: format!("ILP line missing field set: {line}"),
        })?;

        // Optionally split timestamp off the trailing rest.
        let (fields_part, timestamp_str) = split_ilp_space(rest)
            .map(|(f, t)| (f, Some(t)))
            .unwrap_or((rest, None));

        // Derive measurement and tags.
        let mut key_iter = key_part.splitn(2, ',');
        let measurement = key_iter.next().unwrap_or("unknown").to_string();

        let mut tags: Vec<(String, String)> = Vec::new();
        if let Some(tag_str) = key_iter.next() {
            for kv in tag_str.split(',') {
                if let Some((k, v)) = kv.split_once('=') {
                    tags.push((k.to_string(), v.to_string()));
                }
            }
        }

        // Parse fields — use the first numeric field as the sample value.
        let mut value_opt: Option<f64> = None;
        for kv in fields_part.split(',') {
            if let Some((_k, v)) = kv.split_once('=')
                && let Some(f) = parse_numeric(v)
            {
                value_opt = Some(f);
                break;
            }
        }

        let value = value_opt.unwrap_or(0.0);

        // Parse timestamp: nanoseconds → milliseconds.
        let timestamp_ms = timestamp_str
            .and_then(|s| s.parse::<i64>().ok())
            .map(|ns| ns / 1_000_000)
            .unwrap_or_else(crate::runtime::now_millis_i64);

        out.push((
            measurement,
            tags,
            MetricSample {
                timestamp_ms,
                value,
            },
        ));
    }

    Ok(out)
}

fn split_ilp_space(s: &str) -> Option<(&str, &str)> {
    let bytes = s.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'\\' {
            i += 2;
            continue;
        }
        if bytes[i] == b' ' {
            return Some((&s[..i], s[i + 1..].trim_start()));
        }
        i += 1;
    }
    None
}

fn parse_numeric(v: &str) -> Option<f64> {
    if let Some(stripped) = v.strip_suffix('i') {
        return stripped.parse::<i64>().ok().map(|n| n as f64);
    }
    v.parse::<f64>().ok()
}

// ── MessagePack decoder ───────────────────────────────────────────────────────

/// Decode a msgpack-encoded array of sample objects.
///
/// Expected shape: `[{metric, value, <time column>?, tags?}, ...]`
/// or a single object `{metric, value, <time column>?, tags?}`. The time
/// column is the declared `time_key`, else a conventional name; its cell
/// takes any shape `time_cell_millis` reads.
pub(super) fn parse_msgpack(
    payload: &[u8],
    time_key: Option<&str>,
) -> Result<Vec<ParsedSample>, LiteError> {
    let top: Value = zerompk::from_msgpack(payload).map_err(|e| LiteError::Serialization {
        detail: format!("msgpack timeseries payload: {e}"),
    })?;

    match top {
        Value::Array(items) => items
            .into_iter()
            .map(|item| decode_msgpack_sample(item, time_key))
            .collect(),
        obj @ Value::Object(_) => decode_msgpack_sample(obj, time_key).map(|s| vec![s]),
        _ => Err(LiteError::Serialization {
            detail: "msgpack timeseries payload must be an object or array of objects".into(),
        }),
    }
}

fn decode_msgpack_sample(v: Value, time_key: Option<&str>) -> Result<ParsedSample, LiteError> {
    let Value::Object(map) = v else {
        return Err(LiteError::Serialization {
            detail: "each msgpack timeseries sample must be an object".into(),
        });
    };

    let metric = match map.get("metric").or_else(|| map.get("name")) {
        Some(Value::String(s)) => s.clone(),
        _ => "value".to_string(),
    };

    let value = match map.get("value") {
        Some(Value::Float(f)) => *f,
        Some(Value::Integer(i)) => *i as f64,
        _ => 0.0,
    };

    let mut timestamp_ms: Option<i64> = None;
    for (key, cell) in &map {
        if is_time_column(key, time_key) {
            timestamp_ms = time_cell_millis(cell, key)?;
            break;
        }
    }
    let timestamp_ms = timestamp_ms.unwrap_or_else(crate::runtime::now_millis_i64);

    let tags = match map.get("tags") {
        Some(Value::Object(t)) => t
            .iter()
            .map(|(k, v)| {
                let val = match v {
                    Value::String(s) => s.clone(),
                    other => format!("{other:?}"),
                };
                (k.clone(), val)
            })
            .collect(),
        _ => Vec::new(),
    };

    Ok((
        metric,
        tags,
        MetricSample {
            timestamp_ms,
            value,
        },
    ))
}

// ── Structured / samples decoder ──────────────────────────────────────────────

/// Decode a structured payload: msgpack-encoded `Vec<MetricSample>` with
/// a flat metric name stored at key `"_metric"` in the outer object, or
/// a msgpack array of `{metric, value, timestamp_ms}` objects.
///
/// This is the format produced by the CP when it can enumerate rows at
/// planning time (SQL VALUES path). It falls back to msgpack object decode.
pub(super) fn parse_structured(
    payload: &[u8],
    time_key: Option<&str>,
) -> Result<Vec<ParsedSample>, LiteError> {
    // Try as flat JSON array of MetricSample objects (CP-produced path with
    // surrogate pre-assignment). MetricSample is serde-only (not zerompk),
    // so try JSON decode first before falling back to msgpack object decode.
    if let Ok(samples) = sonic_rs::from_slice::<Vec<MetricSample>>(payload) {
        return Ok(samples
            .into_iter()
            .map(|s| ("value".to_string(), Vec::new(), s))
            .collect());
    }

    // Fall back to object/array decode.
    parse_msgpack(payload, time_key)
}
