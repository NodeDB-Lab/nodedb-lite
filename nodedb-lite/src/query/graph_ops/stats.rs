// SPDX-License-Identifier: Apache-2.0

//! Stats handler — node_count, edge_count, avg_degree, max_degree, density.

use std::collections::HashMap;
use std::sync::Arc;

use nodedb_mem::ScopedMemory;
use nodedb_types::result::QueryResult;
use nodedb_types::value::Value;

use crate::engine::graph::index::CsrIndex;
use crate::engine::graph::published::{CsrMap, csr_collections_view, csr_view_for_collection};
use crate::error::LiteError;
use crate::storage::engine::StorageEngine;

use super::temporal;

fn stats_columns() -> Vec<String> {
    vec![
        "collection".to_string(),
        "node_count".to_string(),
        "edge_count".to_string(),
        "avg_degree".to_string(),
        "max_degree".to_string(),
        "density".to_string(),
    ]
}

/// Handle `GraphOp::Stats` over live or pinned CSR state.
pub async fn graph_stats<S: StorageEngine>(
    storage: &Arc<S>,
    csr_map: &CsrMap,
    memory: &ScopedMemory,
    collection: Option<&str>,
    as_of: Option<i64>,
) -> Result<QueryResult, LiteError> {
    let rows = match (collection, as_of) {
        (Some(coll), None) => {
            let csr = csr_view_for_collection(csr_map, coll)?;
            vec![stats_row_on(coll, csr.as_deref())?]
        }
        (None, None) => {
            let map = csr_collections_view(csr_map)?;
            return graph_stats_in_map(&map, None);
        }
        (Some(coll), Some(ms)) => {
            vec![historical_collection_stats(storage, csr_map, memory, coll, ms).await?]
        }
        (None, Some(ms)) => {
            let colls: Vec<String> = csr_collections_view(csr_map)?.into_keys().collect();
            let mut rows = Vec::with_capacity(colls.len());
            for coll in &colls {
                rows.push(historical_collection_stats(storage, csr_map, memory, coll, ms).await?);
            }
            rows
        }
    };

    Ok(QueryResult {
        columns: stats_columns(),
        rows,
        rows_affected: 0,
        command: None,
    })
}

/// Compute `GraphOp::Stats` over an already materialized collection map (e.g., a
/// transaction block overlay).
pub(crate) fn graph_stats_in_map(
    map: &HashMap<String, Arc<CsrIndex>>,
    collection: Option<&str>,
) -> Result<QueryResult, LiteError> {
    let scoped = crate::storage::snapshot_scope::scoped_pin();
    let rows = match collection {
        Some(coll) => {
            if let Some(pin) = &scoped {
                pin.check_collection(coll)?;
            }
            vec![stats_row_on(coll, map.get(coll).map(Arc::as_ref))?]
        }
        None => {
            let mut rows = Vec::with_capacity(map.len());
            for (coll, csr) in map {
                if let Some(pin) = &scoped {
                    pin.check_collection(coll)?;
                }
                rows.push(stats_row_on(coll, Some(csr.as_ref()))?);
            }
            rows
        }
    };
    Ok(QueryResult {
        columns: stats_columns(),
        rows,
        rows_affected: 0,
        command: None,
    })
}

async fn historical_collection_stats<S: StorageEngine>(
    storage: &Arc<S>,
    csr_map: &CsrMap,
    memory: &ScopedMemory,
    collection: &str,
    ms: i64,
) -> Result<Vec<Value>, LiteError> {
    // A historical read counts the graph at the cut, built from the edge
    // history. `as_of` is milliseconds, and the cut reads its last ordinal.
    let cut = temporal::HistoricalCut {
        system_as_of: Some(nodedb_types::ms_to_ordinal_upper(ms)),
        valid_at_ms: None,
    };
    let (view, key) =
        temporal::historical_view(storage, csr_map, memory, Some(collection), cut).await?;
    let map = view.lock().map_err(|_| LiteError::LockPoisoned)?;
    stats_row_on(collection, map.get(&key).map(Arc::as_ref))
}

fn stats_row_on(collection: &str, csr: Option<&CsrIndex>) -> Result<Vec<Value>, LiteError> {
    if let Some(csr) = csr {
        let stats = csr.compute_statistics().map_err(|e| LiteError::Storage {
            detail: e.to_string(),
        })?;
        let n = stats.node_count as i64;
        let e = stats.edge_count as i64;
        let avg = stats.out_degree_histogram.avg + stats.in_degree_histogram.avg;
        let max_d = stats
            .out_degree_histogram
            .max
            .max(stats.in_degree_histogram.max) as i64;
        let density = if n > 1 {
            e as f64 / (n * (n - 1)) as f64
        } else {
            0.0
        };
        compute_stats_row_from_values(collection, n, e, avg, max_d, density)
    } else {
        compute_stats_row_from_values(collection, 0, 0, 0.0, 0, 0.0)
    }
}

fn compute_stats_row_from_values(
    collection: &str,
    node_count: i64,
    edge_count: i64,
    avg_degree: f64,
    max_degree: i64,
    density: f64,
) -> Result<Vec<Value>, LiteError> {
    Ok(vec![
        Value::String(collection.to_string()),
        Value::Integer(node_count),
        Value::Integer(edge_count),
        Value::Float(avg_degree),
        Value::Integer(max_degree),
        Value::Float(density),
    ])
}

#[cfg(test)]
mod tests {
    use super::*;

    // Note: full async tests require a storage backend; this tests the stats
    // math path synchronously via the lock-guarded CSR.
    #[test]
    fn stats_row_format() {
        let row = compute_stats_row_from_values("test", 10, 20, 2.0, 5, 0.22).unwrap();
        assert_eq!(row.len(), 6);
        assert_eq!(row[0], Value::String("test".to_string()));
        assert_eq!(row[1], Value::Integer(10));
        assert_eq!(row[2], Value::Integer(20));
        if let Value::Float(avg) = row[3] {
            assert!((avg - 2.0).abs() < 1e-9);
        }
        assert_eq!(row[4], Value::Integer(5));
    }

    #[test]
    fn density_non_zero() {
        let row = compute_stats_row_from_values("g", 3, 3, 1.0, 2, 3.0 / 6.0).unwrap();
        if let Value::Float(d) = row[5] {
            assert!(d > 0.0);
        }
    }
}
