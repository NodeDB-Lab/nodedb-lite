// SPDX-License-Identifier: Apache-2.0
//! Document reads at a system-time cut.
//!
//! A bitemporal schemaless collection keeps every version in its history.
//! An `AS OF SYSTEM TIME` read, an all-versions read, and a valid-time read
//! come from that history. A current read with no valid time reads the CRDT
//! store, as [`super::reads`] does. Every read answers the `id` / `data`
//! shape of [`super::reads::scan`].

use std::collections::HashMap;

use nodedb_columnar::VersionCut;
use nodedb_query::scan_filter::ScanFilter;
use nodedb_types::columnar::schema::{TS_SYSTEM, TS_VALID_FROM, TS_VALID_UNTIL};
use nodedb_types::result::QueryResult;
use nodedb_types::value::Value;
use nodedb_types::{Namespace, SystemTimeScope};

use crate::engine::document::history::key::{coll_prefix, parse_sys_from};
use crate::engine::document::history::ops::{is_bitemporal, versioned_get_as_of};
use crate::engine::document::history::value::{DecodedVersion, VersionTag, decode_value};
use crate::error::LiteError;
use crate::query::engine::LiteQueryEngine;
use crate::query::query_ops::joins::common::decode_filters;
use crate::query::system_cut::read_cut;
use crate::storage::engine::StorageEngine;

use super::reads;

/// The history versions a document read selects.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct HistoryCut {
    /// `Current` selects the newest version of each document.
    pub cut: VersionCut,
    /// The `FOR VALID_TIME CONTAINS` instant. `None` applies no filter.
    pub valid_at_ms: Option<i64>,
}

/// The history read a document read at `scope` needs, per [`read_cut`].
///
/// `None` means a current read with no valid time: the CRDT or strict store
/// answers it. A valid time on a collection that is not bitemporal answers
/// `LiteError::Unsupported`. A strict collection answers
/// `LiteError::Unsupported` for any history read: Lite reads no strict
/// history at a cut.
pub(crate) async fn history_cut<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    collection: &str,
    scope: SystemTimeScope,
    valid_at_ms: Option<i64>,
) -> Result<Option<HistoryCut>, LiteError> {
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
    if strict.is_some() {
        return Err(LiteError::Unsupported {
            detail: format!(
                "strict document read of '{collection}' at {scope:?} with valid time \
                 {valid_at_ms:?}: Lite reads no strict history at a cut"
            ),
        });
    }
    Ok(Some(HistoryCut { cut, valid_at_ms }))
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
        limit,
        offset,
    } = read;
    let filters = decode_filters(filters)?;
    let history = history_cut(engine, collection, scope, valid_at_ms).await?;
    let result = match (history, filters.is_empty()) {
        (None, true) => return reads::scan(engine, collection, limit, offset).await,
        (None, false) => reads::scan(engine, collection, usize::MAX, 0).await?,
        (Some(cut), _) => {
            let rows = history_rows(&*engine.storage, collection, cut).await?;
            data_result(rows)?
        }
    };
    let QueryResult { columns, rows, .. } = result;
    let mut kept = Vec::new();
    for row in rows {
        if filters.is_empty() || row_matches(&columns, &row, &filters, engine)? {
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
    data_result(rows)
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
) -> Result<Vec<(String, HashMap<String, Value>)>, LiteError> {
    let prefix = coll_prefix(collection);
    let entries = storage
        .scan_prefix(Namespace::DocumentHistory, &prefix)
        .await?;
    let mut versions = Vec::with_capacity(entries.len());
    for (key, value) in &entries {
        let id = history_doc_id(collection, &prefix, key)?;
        let system_from = parse_sys_from(key).ok_or_else(|| LiteError::Serialization {
            detail: format!("document history key of '{collection}' has no system time"),
        })?;
        versions.push((id, system_from, decode_value(value)?));
    }
    match cut.cut {
        VersionCut::Current => visible_at(collection, versions, i64::MAX, cut.valid_at_ms),
        VersionCut::At(ordinal) => visible_at(collection, versions, ordinal, cut.valid_at_ms),
        VersionCut::All => every_version(collection, versions, cut.valid_at_ms),
    }
}

/// One stored version: document id, system-time ordinal, decoded value.
type Version = (String, i64, DecodedVersion);

/// The version visible at `ordinal` of each document, when it is live and
/// covers `valid_at_ms`. Keys ascend by id, then by system time.
fn visible_at(
    collection: &str,
    versions: Vec<Version>,
    ordinal: i64,
    valid_at_ms: Option<i64>,
) -> Result<Vec<(String, HashMap<String, Value>)>, LiteError> {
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
) -> Result<Vec<(String, HashMap<String, Value>)>, LiteError> {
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

/// The document id of a history key `{collection}:{id}\x00{system_from}`.
fn history_doc_id(collection: &str, prefix: &[u8], key: &[u8]) -> Result<String, LiteError> {
    let rest = key.get(prefix.len()..).unwrap_or_default();
    let end = rest.iter().rposition(|&b| b == 0).unwrap_or(rest.len());
    std::str::from_utf8(&rest[..end])
        .map(str::to_owned)
        .map_err(|e| LiteError::Serialization {
            detail: format!("document history id of '{collection}' is not UTF-8: {e}"),
        })
}

/// The fields of a stored MessagePack body. An empty body has no fields.
pub(crate) fn body_object(
    collection: &str,
    body: &[u8],
) -> Result<HashMap<String, Value>, LiteError> {
    if body.is_empty() {
        return Ok(HashMap::new());
    }
    match nodedb_types::json_msgpack::value_from_msgpack(body) {
        Ok(Value::Object(fields)) => Ok(fields),
        Ok(other) => Err(LiteError::Serialization {
            detail: format!(
                "document history body of '{collection}' is {}, expected an object",
                other.type_name()
            ),
        }),
        Err(e) => Err(LiteError::Serialization {
            detail: format!("document history body of '{collection}': {e}"),
        }),
    }
}

/// History rows in the `id` / `data` shape, `data` the zerompk document.
fn data_result(rows: Vec<(String, HashMap<String, Value>)>) -> Result<QueryResult, LiteError> {
    let mut out = Vec::with_capacity(rows.len());
    for (id, fields) in rows {
        let data = zerompk::to_msgpack_vec(&Value::Object(fields)).map_err(|e| {
            LiteError::Serialization {
                detail: format!("serialize document '{id}': {e}"),
            }
        })?;
        out.push(vec![Value::String(id), Value::Bytes(data)]);
    }
    Ok(QueryResult {
        columns: vec!["id".into(), "data".into()],
        rows: out,
        rows_affected: 0,
        command: None,
    })
}

/// Whether one scan row passes `filters`.
///
/// A schemaless row matches on its decoded `data` document plus `id`. A
/// strict row matches on its columns.
fn row_matches<S: StorageEngine>(
    columns: &[String],
    row: &[Value],
    filters: &[ScanFilter],
    engine: &LiteQueryEngine<S>,
) -> Result<bool, LiteError> {
    let mut doc: HashMap<String, Value> = HashMap::new();
    for (column, value) in columns.iter().zip(row) {
        match (column.as_str(), value) {
            ("data", Value::Bytes(bytes)) if !is_strict_shape(columns) => {
                let decoded: Value =
                    zerompk::from_msgpack(bytes).map_err(|e| LiteError::Serialization {
                        detail: format!("decode scanned document: {e}"),
                    })?;
                if let Value::Object(fields) = decoded {
                    doc.extend(fields);
                }
            }
            ("id", _) if !is_strict_shape(columns) => {
                doc.entry(column.clone()).or_insert_with(|| value.clone());
            }
            _ => {
                doc.insert(column.clone(), value.clone());
            }
        }
    }
    Ok(ScanFilter::all_match_value(
        filters,
        &Value::Object(doc),
        &engine.crs_context(),
    )?)
}

/// Whether `columns` is the strict column list, not the `id` / `data` pair.
fn is_strict_shape(columns: &[String]) -> bool {
    !(columns.len() == 2 && columns[0] == "id" && columns[1] == "data")
}

#[cfg(test)]
mod tests {
    use nodedb_query::scan_filter::FilterOp;
    use nodedb_types::NANOS_PER_MS;

    use super::*;
    use crate::PagedbStorageMem;
    use crate::engine::document::history::ops::{
        set_bitemporal, versioned_put, versioned_tombstone,
    };
    use crate::query::engine::test_engine;

    fn body(version: &str) -> Vec<u8> {
        let doc = Value::Object(HashMap::from([(
            "version".to_string(),
            Value::String(version.to_string()),
        )]));
        nodedb_types::json_msgpack::value_to_msgpack(&doc).expect("encode body")
    }

    /// A bitemporal `docs` with `d1` at ms 100 (v1), ms 200 (v2), and a
    /// delete at ms 300.
    async fn history_engine() -> LiteQueryEngine<PagedbStorageMem> {
        let engine = test_engine().await;
        let storage = &*engine.storage;
        set_bitemporal(storage, "docs", true).await.expect("flag");
        let ms = |ms: i64| ms * NANOS_PER_MS;
        versioned_put(storage, "docs", "d1", &body("v1"), ms(100), None, None)
            .await
            .expect("v1");
        versioned_put(storage, "docs", "d1", &body("v2"), ms(200), None, None)
            .await
            .expect("v2");
        versioned_tombstone(storage, "docs", "d1", ms(300), None)
            .await
            .expect("delete");
        engine
    }

    fn documents(result: &QueryResult) -> Vec<HashMap<String, Value>> {
        assert_eq!(result.columns, vec!["id".to_string(), "data".to_string()]);
        result
            .rows
            .iter()
            .map(|row| match &row[1] {
                Value::Bytes(bytes) => match zerompk::from_msgpack::<Value>(bytes) {
                    Ok(Value::Object(fields)) => fields,
                    other => panic!("data is not an object: {other:?}"),
                },
                other => panic!("data is not bytes: {other:?}"),
            })
            .collect()
    }

    fn version_of(doc: &HashMap<String, Value>) -> Option<&str> {
        match doc.get("version") {
            Some(Value::String(s)) => Some(s.as_str()),
            _ => None,
        }
    }

    #[tokio::test]
    async fn an_as_of_scan_returns_the_old_version() {
        let engine = history_engine().await;
        for (ms, expected) in [(150, "v1"), (250, "v2")] {
            let result = scan_at(&engine, "docs", ScanRead::whole(SystemTimeScope::AsOf(ms)))
                .await
                .expect("scan at cut");
            let docs = documents(&result);
            assert_eq!(docs.len(), 1, "at ms {ms}");
            assert_eq!(version_of(&docs[0]), Some(expected), "at ms {ms}");
        }
        let after_delete = scan_at(&engine, "docs", ScanRead::whole(SystemTimeScope::AsOf(350)))
            .await
            .expect("scan after delete");
        assert!(after_delete.rows.is_empty());
    }

    #[tokio::test]
    async fn a_point_get_reads_the_version_at_the_cut() {
        let engine = history_engine().await;
        let at = |ms| point_get_at(&engine, "docs", "d1", SystemTimeScope::AsOf(ms), None);
        let v1 = at(150).await.expect("point get");
        assert_eq!(version_of(&documents(&v1)[0]), Some("v1"));
        let v2 = at(299).await.expect("point get");
        assert_eq!(version_of(&documents(&v2)[0]), Some("v2"));
        assert!(at(50).await.expect("before first").rows.is_empty());
        assert!(at(300).await.expect("at delete").rows.is_empty());
    }

    #[tokio::test]
    async fn an_all_versions_scan_returns_every_version_with_its_times() {
        let engine = history_engine().await;
        let result = scan_at(
            &engine,
            "docs",
            ScanRead::whole(SystemTimeScope::AllVersions),
        )
        .await
        .expect("all versions");
        let docs = documents(&result);
        let shape: Vec<(Option<&str>, &Value, &Value, &Value)> = docs
            .iter()
            .map(|d| {
                (
                    version_of(d),
                    &d[TS_SYSTEM],
                    &d[TS_VALID_FROM],
                    &d[TS_VALID_UNTIL],
                )
            })
            .collect();
        assert_eq!(
            shape,
            vec![
                (
                    Some("v1"),
                    &Value::Integer(100),
                    &Value::Integer(100),
                    &Value::Integer(i64::MAX)
                ),
                (
                    Some("v2"),
                    &Value::Integer(200),
                    &Value::Integer(200),
                    &Value::Integer(i64::MAX)
                ),
                // The delete repeats the version it ends, under an empty
                // valid interval.
                (
                    Some("v2"),
                    &Value::Integer(300),
                    &Value::Integer(i64::MIN),
                    &Value::Integer(i64::MIN)
                ),
            ]
        );
    }

    #[tokio::test]
    async fn a_scan_filter_matches_the_document_fields() {
        let engine = history_engine().await;
        let filters = zerompk::to_msgpack_vec(&vec![ScanFilter {
            field: "version".into(),
            op: FilterOp::Eq,
            value: Value::String("v2".into()),
            clauses: Vec::new(),
            expr: None,
        }])
        .expect("encode filters");
        let read = ScanRead {
            filters: &filters,
            ..ScanRead::whole(SystemTimeScope::AllVersions)
        };
        let result = scan_at(&engine, "docs", read).await.expect("filtered");
        assert_eq!(result.rows.len(), 2);
    }

    #[tokio::test]
    async fn a_temporal_scope_on_a_plain_collection_is_unsupported() {
        let engine = test_engine().await;
        for scope in [SystemTimeScope::AsOf(150), SystemTimeScope::AllVersions] {
            let err = scan_at(&engine, "plain", ScanRead::whole(scope))
                .await
                .expect_err("refused");
            assert!(
                matches!(&err, LiteError::Unsupported { detail } if detail.contains("'plain'")),
                "{err}"
            );
        }
        let err = point_get_at(&engine, "plain", "d1", SystemTimeScope::Current, Some(1))
            .await
            .expect_err("valid time refused");
        assert!(matches!(err, LiteError::Unsupported { .. }), "{err}");
    }

    #[tokio::test]
    async fn an_all_versions_point_get_is_unsupported() {
        let engine = history_engine().await;
        let err = point_get_at(&engine, "docs", "d1", SystemTimeScope::AllVersions, None)
            .await
            .expect_err("refused");
        assert!(matches!(err, LiteError::Unsupported { .. }), "{err}");
    }
}
