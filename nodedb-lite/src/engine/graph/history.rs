//! Bitemporal history tracking for graph edge collections.
//!
//! When a graph collection is created with `bitemporal=true`, every edge
//! mutation (insert, delete) writes a versioned record to
//! `Namespace::GraphHistory`.
//!
//! History key layout:
//!   `{collection_len_4be}{collection}{edge_key_len_4be}{edge_key}{system_from_8be}`
//!
//! Each name carries its byte length. So the prefix of one collection never
//! opens a row of another, and the prefix of one edge never opens a row of
//! another edge. `edge_key` is the `EdgeId` display form.
//!
//! History value layout:
//!   `{edge_props_msgpack}{valid_from_ms_8be}{valid_until_ms_8be}{system_to_8be}`
//!
//! `system_from` and `system_to` are system-time ordinals in nanoseconds,
//! as Origin stamps them. Valid time stays in milliseconds.
//!
//! `system_to = SYSTEM_TO_CURRENT` (= `i64::MAX as u64`) encodes
//! "still current": the row is not deleted. Using `i64::MAX as u64` (rather
//! than `u64::MAX`) keeps every ordinal representable as an `i64` while
//! remaining distinguishable from any real deletion ordinal.
//!
//! The valid time `[valid_from_ms, valid_until_ms)` is closed-open and holds
//! two's-complement big-endian `i64`s. `valid_until_ms = i64::MAX` leaves it
//! open.
//!
//! The collection-level bitemporal flag is persisted in `Namespace::Meta`
//! under key `graph_bitemporal:{collection}`.

use nodedb_types::Namespace;
use nodedb_types::value::Value;

use crate::error::LiteError;
use crate::storage::engine::{StorageEngine, WriteOp};

/// Meta key prefix for the graph bitemporal flag.
const META_GRAPH_BITEMPORAL_PREFIX: &str = "graph_bitemporal:";

/// Trailer size appended to every history value: the 8-byte big-endian
/// `system_to` ordinal.
const HISTORY_TRAILER_LEN: usize = 8;

/// Size of the valid-time pair stored before the `system_to` trailer.
const VALID_TIME_LEN: usize = 16;

/// Size of the big-endian `system_from` ordinal that ends every history key.
const SYSTEM_FROM_LEN: usize = 8;

/// Sentinel value for `system_to` that marks an edge as "still current"
/// (not yet deleted). Equal to `i64::MAX as u64` so it remains within the
/// positive `i64` range while being larger than any real ordinal.
pub(crate) const SYSTEM_TO_CURRENT: u64 = i64::MAX as u64;

/// An edge version's valid time `[from_ms, until_ms)`, ms since epoch.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EdgeValidTime {
    pub from_ms: i64,
    pub until_ms: i64,
}

impl EdgeValidTime {
    /// The valid time an edge write names, with the defaults Origin applies.
    ///
    /// `from_ms: None` makes the edge valid from `i64::MIN`. `until_ms: None`
    /// leaves the valid time open. `until_ms` without `from_ms` is refused,
    /// and so is an empty interval.
    pub fn resolve(from_ms: Option<i64>, until_ms: Option<i64>) -> Result<Self, LiteError> {
        if from_ms.is_none() && until_ms.is_some() {
            return Err(LiteError::BadRequest {
                detail: "edge valid time: valid_until_ms needs valid_from_ms".into(),
            });
        }
        let valid = Self {
            from_ms: from_ms.unwrap_or(i64::MIN),
            until_ms: until_ms.unwrap_or(i64::MAX),
        };
        if valid.until_ms <= valid.from_ms {
            return Err(LiteError::BadRequest {
                detail: format!(
                    "edge valid time [{}, {}) is empty; valid_until_ms must be after \
                     valid_from_ms",
                    valid.from_ms, valid.until_ms
                ),
            });
        }
        Ok(valid)
    }

    /// Whether `at_ms` falls inside `[from_ms, until_ms)`.
    pub fn contains(&self, at_ms: i64) -> bool {
        self.from_ms <= at_ms && at_ms < self.until_ms
    }
}

/// One stored version of an edge.
#[derive(Debug, Clone, PartialEq)]
pub struct EdgeVersion {
    /// The system-time ordinal the version starts at, in nanoseconds.
    pub system_from: i64,
    /// The ordinal the version ends at. `None` while the version is current.
    pub system_to: Option<i64>,
    pub valid: EdgeValidTime,
    /// The edge's `src`, `dst`, `label` and properties.
    pub properties: Value,
}

/// One stored history row of a collection, with its key decoded.
#[derive(Debug, Clone, PartialEq)]
pub struct HistoryRow {
    /// The `EdgeId` display form of the row's edge.
    pub edge_key: String,
    /// The system-time ordinal the version starts at, in nanoseconds.
    pub system_from: i64,
    /// The raw value: properties, valid time, then the `system_to` trailer.
    pub value: Vec<u8>,
}

/// Query whether a graph collection has bitemporal tracking enabled.
pub async fn is_bitemporal<S: StorageEngine>(
    storage: &S,
    collection: &str,
) -> Result<bool, LiteError> {
    let key = format!("{META_GRAPH_BITEMPORAL_PREFIX}{collection}");
    Ok(storage
        .get(Namespace::Meta, key.as_bytes())
        .await?
        .map(|v| v.first().copied() == Some(1))
        .unwrap_or(false))
}

/// Mark a graph collection as bitemporal. Idempotent.
pub async fn set_bitemporal<S: StorageEngine>(
    storage: &S,
    collection: &str,
    enabled: bool,
) -> Result<(), LiteError> {
    let key = format!("{META_GRAPH_BITEMPORAL_PREFIX}{collection}");
    storage
        .put(Namespace::Meta, key.as_bytes(), &[enabled as u8])
        .await
}

/// Every graph collection with bitemporal tracking enabled.
pub async fn bitemporal_collections<S: StorageEngine>(
    storage: &S,
) -> Result<Vec<String>, LiteError> {
    let prefix = META_GRAPH_BITEMPORAL_PREFIX.as_bytes();
    let entries = storage.scan_prefix(Namespace::Meta, prefix).await?;
    Ok(entries
        .into_iter()
        .filter(|(_, value)| value.first().copied() == Some(1))
        .filter_map(|(key, _)| {
            key.strip_prefix(prefix)
                .and_then(|name| std::str::from_utf8(name).ok())
                .map(str::to_owned)
        })
        .collect())
}

/// The history write that records an edge's insertion.
///
/// `edge_key` is the string form of the edge's id. `props_value` holds the
/// edge's `src`, `dst`, `label` and properties. The version starts at the
/// ordinal `system_from` and stays current.
pub fn edge_insert_op(
    collection: &str,
    edge_key: &str,
    props_value: &Value,
    system_from: i64,
    valid: EdgeValidTime,
) -> Result<WriteOp, LiteError> {
    let mut value = zerompk::to_msgpack_vec(props_value).map_err(|e| LiteError::Serialization {
        detail: e.to_string(),
    })?;
    value.extend_from_slice(&valid.from_ms.to_be_bytes());
    value.extend_from_slice(&valid.until_ms.to_be_bytes());
    value.extend_from_slice(&SYSTEM_TO_CURRENT.to_be_bytes());
    Ok(WriteOp::Put {
        ns: Namespace::GraphHistory,
        key: history_key(collection, edge_key, system_from)?,
        value,
    })
}

/// The history writes that end an edge's current versions at the ordinal
/// `system_to`.
///
/// Reads the edge's history rows and rewrites the trailer of each current
/// one. An edge with no current version needs no write.
pub async fn edge_delete_ops<S: StorageEngine>(
    storage: &S,
    collection: &str,
    edge_key: &str,
    system_to: i64,
) -> Result<Vec<WriteOp>, LiteError> {
    let prefix = edge_history_prefix(collection, edge_key)?;
    let entries = storage
        .scan_prefix(Namespace::GraphHistory, &prefix)
        .await?;

    let mut ops: Vec<WriteOp> = Vec::new();
    for (key, value) in entries {
        if extract_system_to(&value) != Some(SYSTEM_TO_CURRENT) {
            continue;
        }
        let payload_end = value.len() - HISTORY_TRAILER_LEN;
        let mut new_value = value[..payload_end].to_vec();
        new_value.extend_from_slice(&(system_to as u64).to_be_bytes());
        ops.push(WriteOp::Put {
            ns: Namespace::GraphHistory,
            key,
            value: new_value,
        });
    }
    Ok(ops)
}

/// Every stored version of one edge, oldest system time first.
pub async fn edge_versions<S: StorageEngine>(
    storage: &S,
    collection: &str,
    edge_key: &str,
) -> Result<Vec<EdgeVersion>, LiteError> {
    let prefix = edge_history_prefix(collection, edge_key)?;
    let entries = storage
        .scan_prefix(Namespace::GraphHistory, &prefix)
        .await?;
    entries
        .iter()
        .map(|(key, value)| decode_version(&key[prefix.len()..], value))
        .collect()
}

/// Every stored history row of `collection`, in key order.
///
/// A key that does not decode is a corrupted row, and the read fails.
pub async fn collection_rows<S: StorageEngine>(
    storage: &S,
    collection: &str,
) -> Result<Vec<HistoryRow>, LiteError> {
    let prefix = collection_history_prefix(collection)?;
    let entries = storage
        .scan_prefix(Namespace::GraphHistory, &prefix)
        .await?;
    entries
        .into_iter()
        .map(|(key, value)| -> Result<HistoryRow, LiteError> {
            let (edge_key, system_from) = split_row_key(&key[prefix.len()..])?;
            Ok(HistoryRow {
                edge_key: edge_key.to_owned(),
                system_from,
                value,
            })
        })
        .collect()
}

/// Split the part of a history key after its collection prefix into the
/// edge key and the `system_from` ordinal.
fn split_row_key(tail: &[u8]) -> Result<(&str, i64), LiteError> {
    let corrupt = |what: &str| LiteError::Corrupted {
        detail: format!("graph history key: {what}"),
    };
    let (len, rest) = tail
        .split_first_chunk::<4>()
        .ok_or_else(|| corrupt("no edge key length"))?;
    let len = u32::from_be_bytes(*len) as usize;
    if rest.len() != len.saturating_add(SYSTEM_FROM_LEN) {
        return Err(corrupt("edge key length does not match the key"));
    }
    let (edge_key, system_from) = rest.split_at(len);
    let edge_key = std::str::from_utf8(edge_key).map_err(|_| corrupt("edge key is not UTF-8"))?;
    let system_from: [u8; SYSTEM_FROM_LEN] = system_from
        .try_into()
        .map_err(|_| corrupt("no 8-byte system time"))?;
    Ok((edge_key, u64::from_be_bytes(system_from) as i64))
}

/// The valid time of a raw history value, or `None` for a value too short
/// to hold one.
pub(crate) fn decode_valid_time(value: &[u8]) -> Option<EdgeValidTime> {
    let end = value.len().checked_sub(HISTORY_TRAILER_LEN)?;
    let start = end.checked_sub(VALID_TIME_LEN)?;
    let from: [u8; 8] = value[start..start + 8].try_into().ok()?;
    let until: [u8; 8] = value[start + 8..end].try_into().ok()?;
    Some(EdgeValidTime {
        from_ms: i64::from_be_bytes(from),
        until_ms: i64::from_be_bytes(until),
    })
}

/// Numeric weight carried by a raw history value's `"weight"` property, or
/// `1.0` when absent, non-numeric, or malformed.
pub(crate) fn decode_weight(value: &[u8]) -> f64 {
    let Some(props_end) = value
        .len()
        .checked_sub(HISTORY_TRAILER_LEN + VALID_TIME_LEN)
    else {
        return 1.0;
    };
    nodedb_graph::extract_weight_from_properties(&value[..props_end])
}

/// Decode one history row. `key_tail` is the 8-byte `system_from` that
/// follows the edge's key prefix.
fn decode_version(key_tail: &[u8], value: &[u8]) -> Result<EdgeVersion, LiteError> {
    let corrupt = |what: &str| LiteError::Corrupted {
        detail: format!("graph history row: {what}"),
    };
    let system_from: [u8; 8] = key_tail
        .try_into()
        .map_err(|_| corrupt("key does not end in an 8-byte system time"))?;
    let system_to = extract_system_to(value).ok_or_else(|| corrupt("value has no trailer"))?;
    let valid = decode_valid_time(value).ok_or_else(|| corrupt("value has no valid time"))?;
    let props_end = value.len() - HISTORY_TRAILER_LEN - VALID_TIME_LEN;
    let properties = zerompk::from_msgpack::<Value>(&value[..props_end])
        .map_err(|e| corrupt(&format!("properties do not decode: {e}")))?;
    Ok(EdgeVersion {
        system_from: u64::from_be_bytes(system_from) as i64,
        system_to: (system_to != SYSTEM_TO_CURRENT).then_some(system_to as i64),
        valid,
        properties,
    })
}

/// Purge history rows for `collection` whose `system_to` ordinal is below
/// the ordinal `cutoff`.
///
/// Returns the number of history entries deleted.
pub async fn purge_edge_history_before<S: StorageEngine>(
    storage: &S,
    collection: &str,
    cutoff: i64,
) -> Result<u64, LiteError> {
    let prefix = collection_history_prefix(collection)?;
    let entries = storage
        .scan_prefix(Namespace::GraphHistory, &prefix)
        .await?;

    let mut to_delete: Vec<Vec<u8>> = Vec::new();
    for (key, value) in &entries {
        if let Some(system_to) = extract_system_to(value)
            && system_to < SYSTEM_TO_CURRENT
            && (system_to as i64) < cutoff
        {
            to_delete.push(key.clone());
        }
    }

    let count = to_delete.len() as u64;
    let ops: Vec<WriteOp> = to_delete
        .into_iter()
        .map(|key| WriteOp::Delete {
            ns: Namespace::GraphHistory,
            key,
        })
        .collect();

    if !ops.is_empty() {
        storage.batch_write(&ops).await?;
    }
    Ok(count)
}

/// The history key of one edge version: the edge's prefix, then the
/// big-endian `system_from`.
fn history_key(collection: &str, edge_key: &str, system_from: i64) -> Result<Vec<u8>, LiteError> {
    let mut key = edge_history_prefix(collection, edge_key)?;
    key.extend_from_slice(&(system_from as u64).to_be_bytes());
    Ok(key)
}

/// The prefix of every history row of one edge: the collection's prefix,
/// then the length-prefixed edge key.
fn edge_history_prefix(collection: &str, edge_key: &str) -> Result<Vec<u8>, LiteError> {
    let mut prefix = collection_history_prefix(collection)?;
    push_name(&mut prefix, edge_key)?;
    Ok(prefix)
}

/// The prefix of every history row of a collection: the length-prefixed
/// collection name.
fn collection_history_prefix(collection: &str) -> Result<Vec<u8>, LiteError> {
    let mut prefix = Vec::with_capacity(4 + collection.len());
    push_name(&mut prefix, collection)?;
    Ok(prefix)
}

/// Append `name` to `key` after its 4-byte big-endian byte length.
fn push_name(key: &mut Vec<u8>, name: &str) -> Result<(), LiteError> {
    let len = u32::try_from(name.len()).map_err(|_| LiteError::BadRequest {
        detail: format!(
            "graph history: a name of {} bytes is longer than a history key can hold",
            name.len()
        ),
    })?;
    key.extend_from_slice(&len.to_be_bytes());
    key.extend_from_slice(name.as_bytes());
    Ok(())
}

/// Extract the `system_to` ordinal trailer from a history value.
fn extract_system_to(value: &[u8]) -> Option<u64> {
    if value.len() < HISTORY_TRAILER_LEN {
        return None;
    }
    let start = value.len() - HISTORY_TRAILER_LEN;
    let bytes: [u8; 8] = value[start..].try_into().ok()?;
    Some(u64::from_be_bytes(bytes))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn put_value(op: WriteOp) -> Vec<u8> {
        match op {
            WriteOp::Put { value, .. } => value,
            other => panic!("expected a put, got {other:?}"),
        }
    }

    #[test]
    fn history_key_ordering() {
        // An earlier system_from sorts before a later one under one edge_key.
        let k1 = history_key("social", "a->b:follows", 1_000).unwrap();
        let k2 = history_key("social", "a->b:follows", 2_000).unwrap();
        assert!(k1 < k2);
    }

    /// Collection `a` and collection `a:b` share no history row. The old
    /// `{collection}:{edge_key}:` layout gave edge `b:E` of `a` and edge
    /// `E` of `a:b` the same key.
    #[tokio::test]
    async fn a_collection_prefix_never_opens_another_collection() {
        let storage = crate::PagedbStorageMem::open_in_memory().await.unwrap();
        let open = EdgeValidTime::resolve(None, None).unwrap();
        let ops = [
            edge_insert_op("a", "b:E", &Value::Integer(1), 1_000, open).unwrap(),
            edge_insert_op("a:b", "E", &Value::Integer(2), 1_000, open).unwrap(),
            edge_insert_op("a:b", "F", &Value::Integer(3), 1_000, open).unwrap(),
        ];
        storage.batch_write(&ops).await.unwrap();

        let rows = collection_rows(&storage, "a").await.unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].edge_key, "b:E");
        assert_eq!(rows[0].system_from, 1_000);
        let rows = collection_rows(&storage, "a:b").await.unwrap();
        let keys: Vec<&str> = rows.iter().map(|r| r.edge_key.as_str()).collect();
        assert_eq!(keys, ["E", "F"]);

        let versions = edge_versions(&storage, "a", "b:E").await.unwrap();
        assert_eq!(versions.len(), 1);
        assert_eq!(versions[0].properties, Value::Integer(1));
        let versions = edge_versions(&storage, "a:b", "E").await.unwrap();
        assert_eq!(versions.len(), 1);
        assert_eq!(versions[0].properties, Value::Integer(2));

        // Ending and purging the edges of `a` leaves every row of `a:b`.
        let ended = edge_delete_ops(&storage, "a", "b:E", 2_000).await.unwrap();
        assert_eq!(ended.len(), 1);
        storage.batch_write(&ended).await.unwrap();
        assert_eq!(
            purge_edge_history_before(&storage, "a", 3_000)
                .await
                .unwrap(),
            1
        );
        assert!(collection_rows(&storage, "a").await.unwrap().is_empty());
        assert_eq!(collection_rows(&storage, "a:b").await.unwrap().len(), 2);
        assert_eq!(
            edge_versions(&storage, "a:b", "E").await.unwrap()[0].system_to,
            None
        );
    }

    #[test]
    fn a_key_with_a_wrong_edge_key_length_is_corrupted() {
        let mut tail = 5u32.to_be_bytes().to_vec();
        tail.extend_from_slice(b"E");
        tail.extend_from_slice(&1u64.to_be_bytes());
        assert!(matches!(
            split_row_key(&tail),
            Err(LiteError::Corrupted { .. })
        ));
    }

    #[test]
    fn insert_value_carries_valid_time_and_a_current_trailer() {
        let valid = EdgeValidTime {
            from_ms: -5,
            until_ms: 900,
        };
        let value =
            put_value(edge_insert_op("social", "a->b:E", &Value::Null, 100, valid).unwrap());
        assert_eq!(extract_system_to(&value), Some(SYSTEM_TO_CURRENT));
        assert_eq!(decode_valid_time(&value), Some(valid));
        let version = decode_version(&100u64.to_be_bytes(), &value).unwrap();
        assert_eq!(version.system_from, 100);
        assert_eq!(version.system_to, None);
        assert_eq!(version.properties, Value::Null);
    }

    #[test]
    fn system_to_extraction_too_short() {
        assert_eq!(extract_system_to(&[1, 2]), None);
        assert_eq!(decode_valid_time(&[0; 12]), None);
    }

    #[test]
    fn valid_time_defaults_to_all_time() {
        let valid = EdgeValidTime::resolve(None, None).unwrap();
        assert_eq!(
            valid,
            EdgeValidTime {
                from_ms: i64::MIN,
                until_ms: i64::MAX
            }
        );
        assert!(valid.contains(i64::MIN));
        assert!(valid.contains(0));
    }

    #[test]
    fn until_without_from_and_an_empty_interval_are_refused() {
        assert!(matches!(
            EdgeValidTime::resolve(None, Some(10)),
            Err(LiteError::BadRequest { .. })
        ));
        assert!(matches!(
            EdgeValidTime::resolve(Some(10), Some(10)),
            Err(LiteError::BadRequest { .. })
        ));
    }
}
