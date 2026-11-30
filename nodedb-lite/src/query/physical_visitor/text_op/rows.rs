// SPDX-License-Identifier: Apache-2.0

//! The rows a text read admits: its residual filters and RLS filters,
//! evaluated against each stored row of the collection.
//!
//! Both filter slots of a `TextOp` carry zerompk `Vec<ScanFilter>` bytes.
//! Empty bytes admit every row. A row is the CRDT document of the
//! collection. A document with no stored row is not admitted when a filter
//! applies.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};

use nodedb_columnar::VersionCut;
use nodedb_crs::CrsContext;
use nodedb_query::scan_filter::ScanFilter;
use nodedb_types::value::Value;

use crate::engine::crdt::{CrdtEngine, crdt_view_for_collection};
use crate::error::LiteError;
use crate::nodedb::convert::loro_value_to_document;
use crate::query::document_ops::history_reads::{HistoryCut, documents_at};
use crate::query::engine::LiteQueryEngine;
use crate::query::scan_filter_convert::decode_scan_filters;
use crate::storage::engine::StorageEngine;

/// One stored row: its document id and fields.
pub(super) type TextRow = (String, HashMap<String, Value>);

/// The residual filters and RLS filters of one text read, as one AND-group.
pub(super) struct TextRowGate {
    filters: Vec<ScanFilter>,
}

impl TextRowGate {
    /// Decode both filter slots of a text op.
    pub(super) fn new(filters: &[u8], rls_filters: &[u8]) -> Result<Self, LiteError> {
        let mut all = decode_scan_filters(filters)?;
        all.extend(decode_scan_filters(rls_filters)?);
        Ok(Self { filters: all })
    }

    /// Whether the gate admits every row.
    pub(super) fn is_open(&self) -> bool {
        self.filters.is_empty()
    }

    /// Whether `row` passes every filter. An evaluation error, such as a
    /// division by zero, fails the read.
    pub(super) fn admits(&self, row: &Value, crs: &CrsContext<'_>) -> Result<bool, LiteError> {
        Ok(ScanFilter::all_match_value(&self.filters, row, crs)?)
    }
}

/// The document id of every stored row of `collection`.
pub(super) fn collection_ids(
    crdt: &Arc<Mutex<CrdtEngine>>,
    collection: &str,
) -> Result<Vec<String>, LiteError> {
    Ok(crdt_view_for_collection(crdt, collection)?.list_ids(collection))
}

/// Every stored row of `collection`.
pub(super) fn collection_rows(
    crdt: &Arc<Mutex<CrdtEngine>>,
    collection: &str,
) -> Result<Vec<TextRow>, LiteError> {
    let view = crdt_view_for_collection(crdt, collection)?;
    view.list_ids(collection)
        .into_iter()
        .filter_map(|id| {
            let value = view.read(collection, &id)?;
            Some(loro_value_to_document(&id, &value).map(|doc| (id, doc.fields)))
        })
        .collect()
}

/// The ids of the stored rows of `collection` the gate admits. `None` when
/// the gate is open: every document is eligible.
pub(super) fn admitted_ids(
    crdt: &Arc<Mutex<CrdtEngine>>,
    collection: &str,
    gate: &TextRowGate,
    crs: &CrsContext<'_>,
) -> Result<Option<HashSet<String>>, LiteError> {
    if gate.is_open() {
        let _ = crdt_view_for_collection(crdt, collection)?;
        return Ok(None);
    }
    let mut admitted = HashSet::new();
    for (id, fields) in collection_rows(crdt, collection)? {
        if gate.admits(&Value::Object(fields), crs)? {
            admitted.insert(id);
        }
    }
    Ok(Some(admitted))
}

/// Current strict rows use schema columns for residual and RLS filters.
pub(super) async fn admitted_current<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    collection: &str,
    gate: &TextRowGate,
) -> Result<Option<HashSet<String>>, LiteError> {
    let Some(schema) = engine.strict.schema(collection) else {
        if let Some(schema) = engine.columnar.schema(collection)? {
            let mut admitted = HashSet::new();
            let crs = engine.crs_context();
            for values in engine.columnar.list_rows(collection).await? {
                let id = engine.columnar.storage_id_for_row(collection, &values)?;
                if gate.is_open() {
                    admitted.insert(id);
                } else {
                    let fields = schema
                        .columns
                        .iter()
                        .map(|column| column.name.clone())
                        .zip(values)
                        .collect();
                    if gate.admits(&Value::Object(fields), &crs)? {
                        admitted.insert(id);
                    }
                }
            }
            return Ok(Some(admitted));
        }
        return admitted_ids(&engine.crdt, collection, gate, &engine.crs_context());
    };
    let crs = engine.crs_context();
    let mut admitted = HashSet::new();
    let mut cursor = None;
    loop {
        let page = engine
            .strict
            .text_rows_page(collection, cursor.as_deref(), 1024, 1024 * 1024)
            .await?;
        if page.entries.is_empty() {
            break;
        }
        for (key, values) in page.entries {
            let id = engine.strict.storage_id_for_row(collection, &values)?;
            if gate.is_open() {
                admitted.insert(id);
            } else {
                let fields = schema
                    .columns
                    .iter()
                    .map(|c| c.name.clone())
                    .zip(values)
                    .collect();
                if gate.admits(&Value::Object(fields), &crs)? {
                    admitted.insert(id);
                }
            }
            cursor = Some(key);
        }
    }
    Ok(Some(admitted))
}

/// The ids of the documents of `collection` visible at ordinal `at` that the
/// gate admits. The rows are the document bodies at the cut.
pub(super) async fn admitted_at<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    collection: &str,
    gate: &TextRowGate,
    at: i64,
) -> Result<HashSet<String>, LiteError> {
    let cut = HistoryCut {
        cut: VersionCut::At(at),
        valid_at_ms: None,
    };
    let rows = documents_at(engine, collection, cut).await?;
    let crs = engine.crs_context();
    let mut admitted = HashSet::new();
    for (id, fields) in rows {
        if gate.is_open() || gate.admits(&Value::Object(fields), &crs)? {
            admitted.insert(id);
        }
    }
    Ok(admitted)
}

/// Whether `id` is eligible under the result of [`admitted_ids`].
pub(super) fn is_eligible(admitted: Option<&HashSet<String>>, id: &str) -> bool {
    admitted.is_none_or(|ids| ids.contains(id))
}
