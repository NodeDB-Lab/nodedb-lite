//! Timeseries query: scan and aggregation.

use crate::error::LiteError;
use nodedb_types::timeseries::{PartitionState, SeriesId, TimeRange};
use std::collections::HashMap;
use std::sync::Arc;

use super::core::{CollectionTs, FlushedPartition, TimeseriesEngine};

/// Bucket start, sample count, sum, minimum, and maximum.
pub type BucketAggregate = (i64, u64, f64, f64, f64);

pub(super) fn scan_collections(
    collections: &HashMap<String, Arc<CollectionTs>>,
    collection: &str,
    range: &TimeRange,
) -> Result<Vec<(i64, f64, SeriesId)>, LiteError> {
    let Some(coll) = collections.get(collection) else {
        return Ok(Vec::new());
    };

    if coll.timestamps.len() != coll.values.len() || coll.timestamps.len() != coll.series_ids.len()
    {
        return Err(LiteError::Storage {
            detail: format!(
                "native timeseries collection '{collection}' has inconsistent live columns: restore a valid checkpoint"
            ),
        });
    }
    let mut results = Vec::new();
    for partition in &coll.partitions {
        if partition.meta.ended_at.is_some() || partition.meta.state == PartitionState::Deleted {
            continue;
        }
        if partition.meta.max_ts < range.start_ms || partition.meta.min_ts > range.end_ms {
            continue;
        }
        results.extend(
            partition
                .decode_rows()?
                .into_iter()
                .filter(|row| range.contains(row.0)),
        );
    }
    for i in 0..coll.timestamps.len() {
        let ts = coll.timestamps[i];
        if range.contains(ts) {
            results.push((ts, coll.values[i], coll.series_ids[i]));
        }
    }

    results.sort_by_key(|(ts, _, _)| *ts);
    Ok(results)
}

pub(super) fn aggregate_collections_by_bucket(
    collections: &HashMap<String, Arc<CollectionTs>>,
    collection: &str,
    range: &TimeRange,
    bucket_ms: i64,
) -> Result<Vec<BucketAggregate>, LiteError> {
    let rows = scan_collections(collections, collection, range)?;
    if rows.is_empty() || bucket_ms <= 0 {
        return Ok(Vec::new());
    }

    let mut buckets: std::collections::BTreeMap<i64, (u64, f64, f64, f64)> =
        std::collections::BTreeMap::new();

    for (ts, val, _) in &rows {
        // The boundary at or before `ts`, as Origin aligns a bucket.
        let bucket = *ts - ts.rem_euclid(bucket_ms);
        let entry = buckets
            .entry(bucket)
            .or_insert((0, 0.0, f64::INFINITY, f64::NEG_INFINITY));
        entry.0 += 1;
        entry.1 += val;
        if *val < entry.2 {
            entry.2 = *val;
        }
        if *val > entry.3 {
            entry.3 = *val;
        }
    }

    Ok(buckets
        .into_iter()
        .map(|(bucket, (count, sum, min, max))| (bucket, count, sum, min, max))
        .collect())
}

impl TimeseriesEngine {
    /// Scan metric samples in a time range.
    pub fn scan(
        &self,
        collection: &str,
        range: &TimeRange,
    ) -> Result<Vec<(i64, f64, SeriesId)>, LiteError> {
        scan_collections(&self.collections, collection, range)
    }

    /// Aggregate over a time range with time_bucket grouping.
    pub fn aggregate_by_bucket(
        &self,
        collection: &str,
        range: &TimeRange,
        bucket_ms: i64,
    ) -> Result<Vec<BucketAggregate>, LiteError> {
        aggregate_collections_by_bucket(&self.collections, collection, range, bucket_ms)
    }
}

impl FlushedPartition {
    pub(super) fn decode_rows(&self) -> Result<Vec<(i64, f64, SeriesId)>, LiteError> {
        let invalid = |detail: String| LiteError::Storage {
            detail: format!(
                "native timeseries partition '{}' is invalid: {detail}. Restore a valid checkpoint",
                self.key_prefix
            ),
        };
        if self.ts_block.len() < 4
            || self.val_block.len() < 4
            || !self.series_block.len().is_multiple_of(8)
        {
            return Err(invalid(
                "compressed block header or series width is incomplete".into(),
            ));
        }
        let timestamps = nodedb_codec::gorilla::decode_timestamps(&self.ts_block)
            .map_err(|error| invalid(error.to_string()))?;
        let values = nodedb_codec::gorilla::decode_f64(&self.val_block)
            .map_err(|error| invalid(error.to_string()))?;
        let series = TimeseriesEngine::decode_series_ids(&self.series_block);
        if timestamps.len() != values.len()
            || timestamps.len() != series.len()
            || timestamps.len() as u64 != self.meta.row_count
            || timestamps.iter().copied().min() != Some(self.meta.min_ts)
            || timestamps.iter().copied().max() != Some(self.meta.max_ts)
        {
            return Err(invalid(
                "timestamps, values, series, bounds and row count disagree".into(),
            ));
        }
        Ok(timestamps
            .into_iter()
            .zip(values)
            .zip(series)
            .map(|((timestamp, value), series)| (timestamp, value, series))
            .collect())
    }
}
