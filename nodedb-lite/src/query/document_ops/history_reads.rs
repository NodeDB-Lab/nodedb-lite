// SPDX-License-Identifier: Apache-2.0
//! Document reads at a system-time cut.
//!
//! A bitemporal schemaless or strict collection keeps every version in its
//! history. An `AS OF SYSTEM TIME` read, an all-versions read, and a
//! valid-time read come from that history. A current read with no valid
//! time reads the CRDT or strict store, as [`super::reads`] does. Every read
//! answers the shape of [`super::reads::scan`]: `id` / `data` for a
//! schemaless collection, the schema columns for a strict one.

use std::collections::HashMap;

#[cfg(feature = "columnar")]
use nodedb_columnar::VersionCut;
use nodedb_query::scan_filter::ScanFilter;
use nodedb_types::columnar::schema::{TS_SYSTEM, TS_VALID_FROM, TS_VALID_UNTIL};
use nodedb_types::result::QueryResult;
use nodedb_types::value::Value;
use nodedb_types::{Namespace, SystemTimeScope};

use crate::engine::document::history::key::{coll_prefix, decode_versioned_key};
use crate::engine::document::history::ops::{is_bitemporal, versioned_get_as_of};
use crate::engine::document::history::value::{DecodedVersion, VersionTag, decode_value};
use crate::error::LiteError;
use crate::query::engine::LiteQueryEngine;
use crate::query::query_ops::joins::common::decode_filters;
#[cfg(feature = "columnar")]
use crate::query::system_cut::read_cut;
use crate::storage::engine::StorageEngine;

use super::reads;

/// The history versions a document read selects.
#[cfg(feature = "columnar")]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct HistoryCut {
    /// `Current` selects the newest version of each document.
    pub cut: VersionCut,
    /// The `FOR VALID_TIME CONTAINS` instant. `None` applies no filter.
    pub valid_at_ms: Option<i64>,
}

/// Uninhabited placeholder when the `columnar` feature is disabled.
#[cfg(not(feature = "columnar"))]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum HistoryCut {}

/// The history read a document read at `scope` needs, per [`read_cut`].
///
/// `None` means a current read with no valid time: the CRDT or strict store
/// answers it. A valid time on a collection that is not bitemporal answers
/// `LiteError::Unsupported`.
pub(crate) async fn history_cut<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    collection: &str,
    scope: SystemTimeScope,
    valid_at_ms: Option<i64>,
) -> Result<Option<HistoryCut>, LiteError> {
    #[cfg(not(feature = "columnar"))]
    {
        let _ = (engine, collection);
        if scope == SystemTimeScope::Current && valid_at_ms.is_none() {
            return Ok(None);
        }
        Err(LiteError::EngineNotCompiled {
            engine: "bitemporal history reads",
            feature: "columnar",
        })
    }
    #[cfg(feature = "columnar")]
    {
        let strict = engine.strict.schema(collection);
        let bitemporal = match &strict {
            Some(schema) => schema.bitemporal,
            None => is_bitemporal(&*engine.storage, collection).await?,
        };
        let cut = read_cut("document", collection, scope, bitemporal)?;
        if cut == VersionCut::Current && valid_at_ms.is_none() {
            return Ok(None);
        }
        if !bitemporal {
            return Err(LiteError::Unsupported {
                detail: format!(
                    "FOR VALID_TIME on document collection '{collection}': the collection is \
                     not bitemporal, so Lite keeps no valid time for it"
                ),
            });
        }
        Ok(Some(HistoryCut { cut, valid_at_ms }))
    }
}

/// Scan `collection` at `scope`, keep the rows `filters` match, then apply
/// `offset` and `limit`.
///
/// `filters` is a MessagePack `Vec<ScanFilter>`. Each one matches the
/// document's fields, with `id` added when the document has none.
pub(crate) async fn scan_at<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    collection: &str,
    read: ScanRead<'_>,
) -> Result<QueryResult, LiteError> {
    let ScanRead {
        scope,
        valid_at_ms,
        filters,
        rls_filters,
        limit,
        offset,
    } = read;
    let filters = decode_filters(filters)?;
    let rls = decode_filters(rls_filters)?;
    let history = history_cut(engine, collection, scope, valid_at_ms).await?;
    let result = match (history, filters.is_empty() && rls.is_empty()) {
        (None, true) => return reads::scan(engine, collection, limit, offset).await,
        (None, false) => reads::scan(engine, collection, usize::MAX, 0).await?,
        #[cfg(feature = "columnar")]
        (Some(cut), _) => match engine.strict.schema(collection) {
            Some(schema) => QueryResult {
                columns: schema.columns.iter().map(|c| c.name.clone()).collect(),
                rows: engine
                    .strict
                    .rows_at(collection, cut.cut, cut.valid_at_ms)
                    .await?,
                rows_affected: 0,
                command: None,
            },
            None => {
                let identity_col =
                    crate::query::document_rows::identity_column(&*engine.storage, collection)
                        .await?;
                data_result(
                    history_rows(&*engine.storage, collection, cut).await?,
                    &identity_col,
                )?
            }
        },
        #[cfg(not(feature = "columnar"))]
        (Some(cut), _) => match cut {},
    };
    let QueryResult { columns, rows, .. } = result;
    let mut kept = Vec::new();
    for row in rows {
        if (rls.is_empty() && filters.is_empty())
            || row_matches(
                &columns,
                &row,
                &rls,
                &filters,
                engine.strict.schema(collection).is_none(),
                engine,
            )?
        {
            kept.push(row);
        }
    }
    Ok(QueryResult {
        columns,
        rows: kept.into_iter().skip(offset).take(limit).collect(),
        rows_affected: 0,
        command: None,
    })
}

/// The scope, valid time, filters and page of a [`scan_at`] read.
pub(crate) struct ScanRead<'a> {
    pub scope: SystemTimeScope,
    pub valid_at_ms: Option<i64>,
    pub filters: &'a [u8],
    pub rls_filters: &'a [u8],
    pub limit: usize,
    pub offset: usize,
}

impl ScanRead<'_> {
    /// Every row of a read at `scope`, with no filter and no valid time.
    pub(crate) fn whole(scope: SystemTimeScope) -> Self {
        Self {
            scope,
            valid_at_ms: None,
            filters: &[],
            rls_filters: &[],
            limit: usize::MAX,
            offset: 0,
        }
    }
}

/// Fetch the document `document_id` of `collection` at `scope`.
///
/// An all-versions point get answers `LiteError::Unsupported`, as Origin
/// refuses one.
pub(crate) async fn point_get_at<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    collection: &str,
    document_id: &str,
    scope: SystemTimeScope,
    valid_at_ms: Option<i64>,
) -> Result<QueryResult, LiteError> {
    let Some(cut) = history_cut(engine, collection, scope, valid_at_ms).await? else {
        return reads::point_get(engine, collection, document_id).await;
    };
    #[cfg(not(feature = "columnar"))]
    match cut {}
    #[cfg(feature = "columnar")]
    {
        let ordinal = match cut.cut {
            VersionCut::Current => i64::MAX,
            VersionCut::At(ordinal) => ordinal,
            VersionCut::All => {
                return Err(LiteError::Unsupported {
                    detail: format!(
                        "point get of '{document_id}' in '{collection}' at every system-time \
                         version: a point get reads one version"
                    ),
                });
            }
        };
        if let Some(schema) = engine.strict.schema(collection) {
            let pk = Value::String(document_id.to_string());
            let row = engine
                .strict
                .get_at(collection, &pk, ordinal, cut.valid_at_ms)
                .await?;
            return Ok(QueryResult {
                columns: schema.columns.iter().map(|c| c.name.clone()).collect(),
                rows: row.into_iter().collect(),
                rows_affected: 0,
                command: None,
            });
        }
        let identity_col =
            crate::query::document_rows::identity_column(&*engine.storage, collection).await?;
        let version = versioned_get_as_of(
            &*engine.storage,
            collection,
            document_id,
            ordinal,
            cut.valid_at_ms,
        )
        .await?;
        let rows = match version {
            Some(v) => vec![(document_id.to_owned(), body_object(collection, &v.body)?)],
            None => Vec::new(),
        };
        data_result(rows, &identity_col)
    }
}

/// The documents of `collection` the history cut `cut` selects.
///
/// `Current` and `At` answer the version visible at the cut of each
/// document, when it is live and covers the valid time. `All` answers every
/// version in ascending system-time order, ties by id. Each carries
/// `_ts_system` (its system-time millisecond), `_ts_valid_from` and
/// `_ts_valid_until`. A delete version repeats the fields of the version it
/// ends, under the empty valid interval `[i64::MIN, i64::MIN)`. An erased
/// version is no row, and the version before it is never repeated.
pub(crate) async fn history_rows<S: StorageEngine>(
    storage: &S,
    collection: &str,
    cut: HistoryCut,
) -> Result<Vec<DocRow>, LiteError> {
    #[cfg(not(feature = "columnar"))]
    {
        let _ = (storage, collection);
        match cut {}
    }
    #[cfg(feature = "columnar")]
    {
        let prefix = coll_prefix(collection);
        let entries = storage
            .scan_prefix(Namespace::DocumentHistory, &prefix)
            .await?;
        let mut versions = Vec::with_capacity(entries.len());
        for (key, value) in &entries {
            let (_, id, system_from) = decode_versioned_key(key)?;
            versions.push((id, system_from, decode_value(value)?));
        }
        match cut.cut {
            VersionCut::Current => visible_at(collection, versions, i64::MAX, cut.valid_at_ms),
            VersionCut::At(ordinal) => visible_at(collection, versions, ordinal, cut.valid_at_ms),
            VersionCut::All => every_version(collection, versions, cut.valid_at_ms),
        }
    }
}

/// The documents of `collection` the history cut `cut` selects, as
/// `(id, fields)`. A schemaless collection answers [`history_rows`]. A
/// strict collection answers its row history, keyed by canonical internal storage identity.
/// Its fields retain every schema column.
pub(crate) async fn documents_at<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    collection: &str,
    cut: HistoryCut,
) -> Result<Vec<DocRow>, LiteError> {
    #[cfg(not(feature = "columnar"))]
    {
        let _ = (engine, collection);
        match cut {}
    }
    #[cfg(feature = "columnar")]
    {
        let Some(schema) = engine.strict.schema(collection) else {
            return history_rows(&*engine.storage, collection, cut).await;
        };
        let rows = engine
            .strict
            .rows_at(collection, cut.cut, cut.valid_at_ms)
            .await?;
        let mut documents = Vec::with_capacity(rows.len());
        for row in rows {
            let id = engine.strict.storage_id_for_row(collection, &row)?;
            let fields = schema.columns.iter().map(|c| c.name.clone()).zip(row);
            documents.push((id, fields.collect()));
        }
        Ok(documents)
    }
}

/// One stored version: document id, system-time ordinal, decoded value.
type Version = (String, i64, DecodedVersion);

/// A document id and its decoded fields.
pub(crate) type DocRow = (String, HashMap<String, Value>);

/// The version visible at `ordinal` of each document, when it is live and
/// covers `valid_at_ms`. Keys ascend by id, then by system time.
fn visible_at(
    collection: &str,
    versions: Vec<Version>,
    ordinal: i64,
    valid_at_ms: Option<i64>,
) -> Result<Vec<DocRow>, LiteError> {
    let mut visible: Vec<Version> = Vec::new();
    for version in versions {
        if version.1 > ordinal {
            continue;
        }
        match visible.last_mut() {
            Some(last) if last.0 == version.0 => *last = version,
            _ => visible.push(version),
        }
    }
    let mut rows = Vec::with_capacity(visible.len());
    for (id, _, decoded) in visible {
        if !decoded.is_live() || !covers(valid_at_ms, decoded.valid_from_ms, decoded.valid_until_ms)
        {
            continue;
        }
        let fields = body_object(collection, &decoded.body)?;
        rows.push((id, fields));
    }
    Ok(rows)
}

/// Every version of every document, as [`history_rows`] describes for `All`.
fn every_version(
    collection: &str,
    versions: Vec<Version>,
    valid_at_ms: Option<i64>,
) -> Result<Vec<DocRow>, LiteError> {
    let mut out: Vec<(i64, String, HashMap<String, Value>)> = Vec::new();
    let mut last_live: Option<(String, HashMap<String, Value>)> = None;
    for (id, system_from, decoded) in versions {
        let (valid_from, valid_until, mut fields) = match decoded.tag {
            VersionTag::Live => {
                let fields = body_object(collection, &decoded.body)?;
                last_live = Some((id.clone(), fields.clone()));
                (decoded.valid_from_ms, decoded.valid_until_ms, fields)
            }
            VersionTag::Tombstone => match last_live.take() {
                Some((live_id, fields)) if live_id == id => (i64::MIN, i64::MIN, fields),
                _ => continue,
            },
            VersionTag::GdprErased => {
                last_live = None;
                continue;
            }
        };
        if !covers(valid_at_ms, valid_from, valid_until) {
            continue;
        }
        fields.insert(
            TS_SYSTEM.to_string(),
            Value::Integer(nodedb_types::ordinal_to_ms(system_from)),
        );
        fields.insert(TS_VALID_FROM.to_string(), Value::Integer(valid_from));
        fields.insert(TS_VALID_UNTIL.to_string(), Value::Integer(valid_until));
        out.push((system_from, id, fields));
    }
    out.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(&b.1)));
    Ok(out
        .into_iter()
        .map(|(_, id, fields)| (id, fields))
        .collect())
}

fn covers(valid_at_ms: Option<i64>, valid_from: i64, valid_until: i64) -> bool {
    valid_at_ms.is_none_or(|vt| vt >= valid_from && vt < valid_until)
}

/// The fields of a stored native MessagePack document map.
pub(crate) fn body_object(
    collection: &str,
    body: &[u8],
) -> Result<HashMap<String, Value>, LiteError> {
    let mut fields = crate::nodedb::convert::decode_document_fields(body).map_err(|error| {
        LiteError::Serialization {
            detail: format!("document history body of '{collection}': {error}"),
        }
    })?;
    fields.remove(crate::nodedb::trait_impl::DOC_CAS_VERSION_FIELD);
    Ok(fields)
}

/// History rows in the `<identity>` / `data` shape, `data` the zerompk document.
fn data_result(rows: Vec<DocRow>, identity_column: &str) -> Result<QueryResult, LiteError> {
    let mut out = Vec::with_capacity(rows.len());
    for (id, fields) in rows {
        let data = crate::nodedb::convert::encode_document_fields(&fields)?;
        out.push(vec![Value::String(id), Value::Bytes(data)]);
    }
    Ok(QueryResult {
        columns: crate::query::document_rows::data_columns_for(identity_column),
        rows: out,
        rows_affected: 0,
        command: None,
    })
}

/// Whether one scan row passes `rls` (fail-closed) and `filters`.
///
/// A schemaless row matches on its decoded `data` document plus its identity column. A
/// strict row matches on its columns.
fn row_matches<S: StorageEngine>(
    columns: &[String],
    row: &[Value],
    rls: &[ScanFilter],
    filters: &[ScanFilter],
    schemaless: bool,
    engine: &LiteQueryEngine<S>,
) -> Result<bool, LiteError> {
    let mut doc: HashMap<String, Value> = HashMap::new();
    for (column, value) in columns.iter().zip(row) {
        match (column.as_str(), value) {
            ("data", Value::Bytes(bytes)) if schemaless => {
                doc.extend(crate::nodedb::convert::decode_document_fields(bytes)?);
            }
            _ if schemaless => {
                doc.entry(column.clone()).or_insert_with(|| value.clone());
            }
            _ => {
                doc.insert(column.clone(), value.clone());
            }
        }
    }
    Ok(ScanFilter::rls_then_where_value(
        rls,
        filters,
        &Value::Object(doc),
        &engine.crs_context(),
    )?)
}

#[cfg(test)]
#[path = "history_reads_tests.rs"]
mod tests;
