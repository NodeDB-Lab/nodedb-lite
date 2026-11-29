// SPDX-License-Identifier: Apache-2.0
//! Native row preparation and exact vector target materialization.

use super::metadata::RowMetadata;
use crate::engine::crdt::engine::CrdtUnitWrite;
use crate::error::LiteError;
use crate::nodedb::LockExt;
use crate::query::document_ops::history_writes::HistoryWrite;
use crate::query::engine::LiteQueryEngine;
use crate::storage::engine::StorageEngine;
use nodedb_physical::physical_plan::VectorWriteTargets;
use nodedb_query::scan_filter::ScanFilter;
use nodedb_types::Value;
use std::collections::{BTreeMap, HashMap};

pub(super) fn exact_vector<'a>(
    vectors: &'a BTreeMap<String, Vec<f32>>,
    collection: &str,
    id: &str,
) -> Result<&'a [f32], LiteError> {
    vectors
        .get(id)
        .map(Vec::as_slice)
        .ok_or_else(|| LiteError::Corrupted {
            detail: format!("vector-primary row '{collection}/{id}' has no durable embedding"),
        })
}

pub(super) fn take_vector(
    fields: &mut HashMap<String, Value>,
    field: &str,
    collection: &str,
) -> Result<Vec<f32>, LiteError> {
    match fields.remove(field) {
        Some(Value::Vector(vector)) if !vector.is_empty() => Ok(vector.to_vec()),
        Some(Value::Array(values)) if !values.is_empty() => values
            .into_iter()
            .map(|value| match value {
                Value::Float(value) => Ok(value as f32),
                Value::Integer(value) => Ok(value as f32),
                _ => Err(LiteError::BadRequest {
                    detail: format!(
                        "vector field '{collection}.{field}' contains a nonnumeric value"
                    ),
                }),
            })
            .collect(),
        _ => Err(LiteError::BadRequest {
            detail: format!("vector field '{collection}.{field}' requires a nonempty vector"),
        }),
    }
}

pub(super) fn prepare_row<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    history: &mut HistoryWrite,
    collection: &str,
    id: &str,
    field: &str,
    dim: usize,
    mut fields: HashMap<String, Value>,
) -> Result<loro::LoroValue, LiteError> {
    fields.remove(field);
    fields.insert(
        super::common::EMBEDDING_DIM_FIELD.into(),
        Value::Integer(i64::try_from(dim).map_err(|_| LiteError::BadRequest {
            detail: "vector dimension exceeds i64".into(),
        })?),
    );
    // A vector-primary row stores a vector sidecar, which keeps no field rule.
    let prepared = crate::query::document_ops::field_rules::PreparedFields::derived(fields);
    let fields = crate::nodedb::convert::loro_fields(&prepared)?;
    history.apply(
        &mut engine.crdt.lock_or_recover(),
        collection,
        &[(id, CrdtUnitWrite::Upsert(&fields))],
    )?;
    history
        .read_document(collection, id)
        .ok_or_else(|| LiteError::Corrupted {
            detail: format!("vector-primary row '{collection}/{id}' has no prepared postimage"),
        })
}

pub(super) fn protect_key(
    metadata: &RowMetadata,
    collection: &str,
    id: &str,
    previous: Option<&loro::LoroValue>,
    fields: &HashMap<String, Value>,
) -> Result<(), LiteError> {
    let Some(proposed) = fields.get(&metadata.primary_key) else {
        return Ok(());
    };
    if let Some(previous) = previous {
        let old = crate::nodedb::convert::loro_value_to_value(previous)?;
        if let Some(old) = old.get(&metadata.primary_key) {
            if proposed != old {
                return Err(LiteError::BadRequest {
                    detail: format!(
                        "primary-key column '{}' in '{collection}' cannot change",
                        metadata.primary_key
                    ),
                });
            }
            return Ok(());
        }
    }
    if crate::query::value_utils::value_to_string(proposed) != id {
        return Err(LiteError::BadRequest {
            detail: format!(
                "primary-key column '{}' differs from vector identity '{id}'",
                metadata.primary_key
            ),
        });
    }
    Ok(())
}

pub(super) fn resolve_targets(
    metadata: &RowMetadata,
    rows: &BTreeMap<String, loro::LoroValue>,
    vectors: &BTreeMap<String, Vec<f32>>,
    collection: &str,
    field: &str,
    targets: &VectorWriteTargets,
    crs: &nodedb_crs::CrsContext<'_>,
) -> Result<Vec<String>, LiteError> {
    match targets {
        VectorWriteTargets::Surrogates(ids) => Ok(ids
            .iter()
            .map(ToString::to_string)
            .filter(|id| rows.contains_key(id))
            .collect()),
        VectorWriteTargets::Predicate(bytes) => {
            let filters = crate::query::scan_filter_convert::decode_scan_filters(bytes)?;
            let mut hits = Vec::new();
            for (id, row) in rows {
                let row =
                    metadata.public_row(id, row, field, exact_vector(vectors, collection, id)?)?;
                if ScanFilter::all_match_value(&filters, &row, crs)? {
                    hits.push(id.clone());
                }
            }
            Ok(hits)
        }
    }
}
