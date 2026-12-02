// SPDX-License-Identifier: Apache-2.0
//! Checked batch preimages with one read and decode per referenced segment.

use std::collections::{BTreeMap, HashMap};

use nodedb_columnar::{VersionCut, pk_index::RowLocation, reader::decoded_cell_value};
use nodedb_types::Value;

use super::segments::{columnar_err_to_lite, load_segment_bytes};
use super::state::CollectionState;
use crate::error::LiteError;
use crate::storage::engine::StorageEngine;

pub(super) type FlushedRows = HashMap<Vec<u8>, Vec<Value>>;

pub(super) fn checked_key(
    state: &CollectionState,
    collection: &str,
    values: &[Value],
) -> Result<Vec<u8>, LiteError> {
    for (column, value) in state.mutation.schema().columns.iter().zip(values) {
        if column.primary_key && matches!(value, Value::Null) {
            return Err(LiteError::NotNullViolation {
                collection: collection.into(),
                column: column.name.clone(),
            });
        }
    }
    state
        .mutation
        .encode_pk_from_row(values)
        .map_err(columnar_err_to_lite)
}

/// Retain only requested rows; decoded segment columns are released after each segment.
pub(super) async fn load_flushed_rows<S: StorageEngine>(
    storage: &S,
    state: &CollectionState,
    collection: &str,
    keys: &[Vec<u8>],
) -> Result<FlushedRows, LiteError> {
    let mut segments: BTreeMap<u64, BTreeMap<Vec<u8>, RowLocation>> = BTreeMap::new();
    for key in keys {
        if let Some(location) = state.mutation.pk_index().get(key).copied() {
            check_location(state, collection, location)?;
            if location.segment_id != state.mutation.memtable_segment_id() {
                segments
                    .entry(location.segment_id)
                    .or_default()
                    .insert(key.clone(), location);
            }
        }
    }
    let mut rows = HashMap::new();
    for (segment, requested) in segments {
        let meta = state
            .segments
            .iter()
            .find(|meta| u64::from(meta.segment_id) == segment)
            .ok_or_else(|| {
                invalid(
                    collection,
                    format!("PK references missing segment {segment}"),
                )
            })?;
        for (key, values) in read_segment_rows(
            storage,
            collection,
            meta,
            state.profile_tag(),
            state.mutation.schema(),
            requested,
        )
        .await?
        {
            check_bound_key(state, collection, &key, &values)?;
            rows.insert(key, values);
        }
    }
    Ok(rows)
}

pub(super) async fn read_segment_rows<S: StorageEngine>(
    storage: &S,
    collection: &str,
    meta: &super::state::SegmentMeta,
    profile: u8,
    schema: &nodedb_types::columnar::ColumnarSchema,
    requested: BTreeMap<Vec<u8>, RowLocation>,
) -> Result<Vec<(Vec<u8>, Vec<Value>)>, LiteError> {
    let segment = meta.segment_id;
    let mut rows = Vec::with_capacity(requested.len());
    let bytes = load_segment_bytes(storage, collection, meta.blob_id)
        .await?
        .ok_or_else(|| {
            invalid(
                collection,
                format!("segment {segment} blob {} is missing", meta.blob_id),
            )
        })?;
    let reader =
        nodedb_columnar::reader::SegmentReader::open(&bytes).map_err(columnar_err_to_lite)?;
    super::schema_witness::check_segment_witness(collection, meta, &reader, profile)?;
    let mut column_indices = HashMap::with_capacity(reader.column_count());
    for (index, column) in reader.footer().columns.iter().enumerate() {
        if column_indices.insert(column.name.as_str(), index).is_some() {
            return Err(invalid(
                collection,
                format!("segment {segment} repeats column '{}'", column.name),
            ));
        }
    }
    let mut decoded = Vec::with_capacity(schema.columns.len());
    for column in &schema.columns {
        let index = column_indices.get(column.name.as_str()).copied();
        if let Some(index) = index
            && meta.written_schema.columns[index].column_type != column.column_type
        {
            return Err(invalid(
                collection,
                format!(
                    "segment {segment} column '{}' changed its declared type",
                    column.name
                ),
            ));
        }
        decoded.push(
            index
                .map(|index| reader.read_column(index).map_err(columnar_err_to_lite))
                .transpose()?,
        );
    }
    for (key, location) in requested {
        if u64::from(location.row_index) >= reader.row_count() {
            return Err(invalid(
                collection,
                format!("segment {segment} has no row {}", location.row_index),
            ));
        }
        let values = decoded
            .iter()
            .zip(&schema.columns)
            .map(|(data, column)| match data {
                Some(data) => {
                    decoded_cell_value(data, location.row_index as usize, &column.column_type)
                        .map_err(columnar_err_to_lite)
                }
                None => Ok(Value::Null),
            })
            .collect::<Result<Vec<_>, _>>()?;
        rows.push((key, values));
    }
    Ok(rows)
}

pub(super) fn stored_row(
    state: &CollectionState,
    collection: &str,
    key: &[u8],
    flushed: &mut FlushedRows,
) -> Result<Option<Vec<Value>>, LiteError> {
    let Some(location) = state.mutation.pk_index().get(key).copied() else {
        return Ok(None);
    };
    check_location(state, collection, location)?;
    let row = if location.segment_id == state.mutation.memtable_segment_id() {
        state
            .mutation
            .lookup_memtable_row_by_pk(key)
            .map_err(columnar_err_to_lite)?
    } else {
        flushed.remove(key)
    }
    .ok_or_else(|| invalid(collection, "PK references an unreadable current row"))?;
    check_bound_key(state, collection, key, &row)?;
    Ok(Some(row))
}

fn check_location(
    state: &CollectionState,
    collection: &str,
    location: RowLocation,
) -> Result<(), LiteError> {
    if state.mutation.sys_from_at(location).is_none()
        || !state
            .mutation
            .row_visible(location.segment_id, location.row_index, VersionCut::Current)
    {
        return Err(invalid(
            collection,
            format!(
                "PK references unstamped or ended row {}:{}",
                location.segment_id, location.row_index
            ),
        ));
    }
    Ok(())
}

fn check_bound_key(
    state: &CollectionState,
    collection: &str,
    key: &[u8],
    row: &[Value],
) -> Result<(), LiteError> {
    if checked_key(state, collection, row)? != key {
        return Err(invalid(
            collection,
            "stored row contradicts its complete primary-key binding",
        ));
    }
    Ok(())
}

fn invalid(collection: &str, detail: impl std::fmt::Display) -> LiteError {
    LiteError::Storage {
        detail: format!("columnar UPSERT on '{collection}': {detail}"),
    }
}
