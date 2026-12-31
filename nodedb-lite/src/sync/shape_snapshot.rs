// SPDX-License-Identifier: Apache-2.0

//! A shape snapshot from Origin, as this replica applies it.
//!
//! Origin answers a `ShapeSubscribe` or `ResyncRequest` with one
//! `ShapeSnapshot` frame: every row the shape matches at the snapshot LSN.
//! Origin sends no partial snapshot. A snapshot it cannot produce in full
//! goes out as a `ShapeSnapshotReject` instead. So a snapshot is complete,
//! and it replaces the shape's rows on this replica:
//!
//! - every row in the snapshot is applied as Origin's post-image;
//! - a local row the shape covers that the snapshot lacks was deleted on
//!   Origin, or left the shape, while this replica was not told. It is
//!   removed, unless another held shape still covers it or a local write of
//!   it still waits to reach Origin.
//!
//! Origin also sends a `CollectionResync` after its push queue for this
//! session dropped rows: one snapshot of a whole collection, covering every
//! shape this replica holds on it. It replaces the collection's rows: every
//! local row of the collection the resync lacks is removed, unless a local
//! write of it still waits to reach Origin. A KV collection's rows are
//! included, keyed by their key.
//!
//! The payload is a MessagePack array of
//! `{id, data, valid_from_ms, valid_until_ms}` envelopes. `data` is the
//! stored row map, and the two bounds are the stored valid interval of the
//! row's current Origin version. Zero or more such arrays can stand back to
//! back, as Origin's scan gathers them.

use std::borrow::Cow;
use std::collections::HashMap;

use nodedb_query::metadata_filter::matches_metadata_filter_with;
use nodedb_query::msgpack_scan::{array_header, extract_field, read_i64, read_str, skip_value};
use nodedb_types::error::{NodeDbError, NodeDbResult};
use nodedb_types::filter::MetadataFilter;
use nodedb_types::sync::shape::{ShapeDefinition, ShapeType};
use nodedb_types::value::Value;

use crate::nodedb::RemoteRow;

/// One snapshot row: its document id, its stored row map as MessagePack,
/// and the stored valid interval of its current Origin version.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SnapshotRow {
    pub id: String,
    pub body: Vec<u8>,
    pub valid_from_ms: i64,
    pub valid_until_ms: i64,
    pub crdt_bytes: Option<Vec<u8>>,
}

impl SnapshotRow {
    /// The row as the upsert it applies.
    pub fn as_remote_row(&self) -> RemoteRow<'_> {
        RemoteRow::Upsert {
            payload: &self.body,
            valid_from_ms: self.valid_from_ms,
            valid_until_ms: self.valid_until_ms,
            crdt_bytes: self.crdt_bytes.as_deref().filter(|b| !b.is_empty()),
        }
    }
}

/// Split a snapshot payload into its rows. An empty payload holds no row.
///
/// An envelope that names no integer bound is refused: a row's interval is
/// never read as all time.
pub fn decode_snapshot_rows(bytes: &[u8]) -> NodeDbResult<Vec<SnapshotRow>> {
    let shape_error = |offset: usize, what: &str| {
        NodeDbError::serialization(
            "msgpack",
            format!(
                "shape snapshot: a {}-byte payload holds {what} at offset {offset}",
                bytes.len()
            ),
        )
    };
    let mut rows = Vec::new();
    let mut pos = 0;
    while pos < bytes.len() {
        let (count, mut at) =
            array_header(bytes, pos).ok_or_else(|| shape_error(pos, "no row array"))?;
        for _ in 0..count {
            let end = skip_value(bytes, at).ok_or_else(|| shape_error(at, "a truncated row"))?;
            let row = bytes
                .get(at..end)
                .ok_or_else(|| shape_error(at, "a truncated row"))?;
            let id = extract_field(row, 0, "id")
                .and_then(|(start, _)| read_str(row, start))
                .ok_or_else(|| shape_error(at, "an envelope with no text id"))?;
            let (start, data_end) = extract_field(row, 0, "data")
                .ok_or_else(|| shape_error(at, "an envelope with no data"))?;
            let body = row
                .get(start..data_end)
                .ok_or_else(|| shape_error(at, "a truncated envelope"))?;
            let bound = |name: &str| {
                extract_field(row, 0, name)
                    .and_then(|(start, _)| read_i64(row, start))
                    .ok_or_else(|| shape_error(at, "an envelope with no integer valid bound"))
            };
            let crdt_bytes = extract_field(row, 0, "crdt_bytes")
                .and_then(|(start, _)| read_msgpack_bin(row, start))
                .filter(|b| !b.is_empty());
            rows.push(SnapshotRow {
                id: id.to_owned(),
                body: body.to_vec(),
                valid_from_ms: bound("valid_from_ms")?,
                valid_until_ms: bound("valid_until_ms")?,
                crdt_bytes,
            });
            at = end;
        }
        pos = at;
    }
    Ok(rows)
}

/// Decode a MessagePack bin8/bin16/bin32 value at `offset`, returning `None`
/// if the byte tag is not binary or truncated.
fn read_msgpack_bin(bytes: &[u8], offset: usize) -> Option<Vec<u8>> {
    let tag = *bytes.get(offset)?;
    let (len, start) = match tag {
        0xc4 => (usize::from(*bytes.get(offset + 1)?), offset + 2),
        0xc5 => (
            usize::from(u16::from_be_bytes(
                bytes.get(offset + 1..offset + 3)?.try_into().ok()?,
            )),
            offset + 3,
        ),
        0xc6 => (
            usize::try_from(u32::from_be_bytes(
                bytes.get(offset + 1..offset + 5)?.try_into().ok()?,
            ))
            .ok()?,
            offset + 5,
        ),
        _ => return None,
    };
    Some(bytes.get(start..start.checked_add(len)?)?.to_vec())
}

/// Which local rows of a collection one shape snapshot speaks for.
#[derive(Debug, Clone, PartialEq)]
pub struct ShapeRowScope {
    /// The row set of the shape the snapshot answers.
    this: RowSet,
    /// The row sets of the other held shapes on the same collection.
    others: Vec<RowSet>,
}

/// The rows one document shape covers.
#[derive(Debug, Clone, PartialEq)]
enum RowSet {
    /// Every row of the collection.
    All,
    /// The rows the predicate matches.
    Matching(MetadataFilter),
    /// Rows this replica cannot decide: the predicate does not decode. Such a
    /// shape removes no row, and it keeps every row another snapshot names
    /// for removal.
    Undecidable,
}

impl RowSet {
    fn of(predicate: &[u8]) -> Self {
        if predicate.is_empty() {
            return Self::All;
        }
        match zerompk::from_msgpack::<MetadataFilter>(predicate) {
            Ok(filter) => Self::Matching(filter),
            Err(_) => Self::Undecidable,
        }
    }

    fn covers(&self, row: &HashMap<String, Value>) -> bool {
        match self {
            Self::All => true,
            Self::Matching(filter) => {
                let lookup = |name: &str| row.get(name).map(Cow::Borrowed);
                matches_metadata_filter_with(&lookup, filter)
            }
            Self::Undecidable => false,
        }
    }
}

impl ShapeRowScope {
    /// The scope of a snapshot for `shape_id`, among the held `shapes`.
    ///
    /// `None` when the shape is not a held document shape: a vector, graph
    /// or array snapshot carries no row set of a collection, and an unknown
    /// shape speaks for no row.
    pub fn for_snapshot<'a>(
        shape_id: &str,
        shapes: impl IntoIterator<Item = &'a ShapeDefinition>,
    ) -> Option<(String, Self)> {
        let shapes: Vec<&ShapeDefinition> = shapes.into_iter().collect();
        let this = shapes.iter().find(|shape| shape.shape_id == shape_id)?;
        let ShapeType::Document {
            collection,
            predicate,
        } = &this.shape_type
        else {
            return None;
        };
        let others = shapes
            .iter()
            .filter(|shape| shape.shape_id != shape_id)
            .filter_map(|shape| match &shape.shape_type {
                ShapeType::Document {
                    collection: other,
                    predicate,
                } if other == collection => Some(RowSet::of(predicate)),
                _ => None,
            })
            .collect();
        Some((
            collection.clone(),
            Self {
                this: RowSet::of(predicate),
                others,
            },
        ))
    }

    /// The scope of a collection resync: it speaks for every row of its
    /// collection.
    pub fn whole_collection() -> Self {
        Self {
            this: RowSet::All,
            others: Vec::new(),
        }
    }

    /// Whether a local row the snapshot lacks leaves this replica: this shape
    /// covers it, and no other held shape does. A row any undecidable shape
    /// on the collection could cover stays.
    pub fn removes(&self, row: &HashMap<String, Value>) -> bool {
        self.this.covers(row)
            && !self
                .others
                .iter()
                .any(|other| matches!(other, RowSet::Undecidable) || other.covers(row))
    }
}

/// What applying one snapshot changed.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ShapeSnapshotApplied {
    /// Snapshot rows applied as Origin's post-image.
    pub applied: usize,
    /// Local rows the shape covered that the snapshot lacked, now removed.
    pub removed: usize,
}

#[cfg(test)]
mod tests {
    use super::*;

    fn envelope_array(rows: &[(&str, serde_json::Value)]) -> Vec<u8> {
        let rows: Vec<serde_json::Value> = rows
            .iter()
            .map(|(id, data)| {
                serde_json::json!({
                    "id": id,
                    "data": data,
                    "valid_from_ms": 100,
                    "valid_until_ms": 200,
                })
            })
            .collect();
        nodedb_types::json_to_msgpack(&serde_json::Value::Array(rows)).expect("encode rows")
    }

    fn shape(id: &str, collection: &str, predicate: Vec<u8>) -> ShapeDefinition {
        ShapeDefinition {
            shape_id: id.into(),
            tenant_id: 1,
            shape_type: ShapeType::Document {
                collection: collection.into(),
                predicate,
            },
            description: String::new(),
            field_filter: Vec::new(),
        }
    }

    fn status_is(status: &str) -> Vec<u8> {
        zerompk::to_msgpack_vec(&MetadataFilter::Eq {
            field: "status".into(),
            value: Value::String(status.into()),
        })
        .expect("encode predicate")
    }

    fn row(status: &str) -> HashMap<String, Value> {
        HashMap::from([("status".to_string(), Value::String(status.into()))])
    }

    #[test]
    fn rows_decode_from_one_or_several_arrays() {
        let mut bytes = envelope_array(&[("a", serde_json::json!({"v": 1}))]);
        bytes.extend(envelope_array(&[("b", serde_json::json!({"v": 2}))]));
        let rows = decode_snapshot_rows(&bytes).expect("decode rows");
        let ids: Vec<&str> = rows.iter().map(|row| row.id.as_str()).collect();
        assert_eq!(ids, ["a", "b"]);
        let body = nodedb_types::json_from_msgpack(&rows[1].body).expect("decode body");
        assert_eq!(body["v"], 2);
        assert_eq!((rows[1].valid_from_ms, rows[1].valid_until_ms), (100, 200));
    }

    #[test]
    fn empty_payload_holds_no_row_and_garbage_is_refused() {
        assert!(decode_snapshot_rows(&[]).expect("empty").is_empty());
        assert!(decode_snapshot_rows(&[0xc1]).is_err());
        let no_id = nodedb_types::json_to_msgpack(&serde_json::json!([{"data": {}}]))
            .expect("encode envelope");
        assert!(decode_snapshot_rows(&no_id).is_err());
        // A row with no named interval is refused, never read as all time.
        let no_bounds =
            nodedb_types::json_to_msgpack(&serde_json::json!([{"id": "a", "data": {}}]))
                .expect("encode envelope");
        assert!(decode_snapshot_rows(&no_bounds).is_err());
    }

    #[test]
    fn a_row_another_shape_covers_stays() {
        let shapes = [
            shape("open", "orders", status_is("open")),
            shape("all", "orders", Vec::new()),
        ];
        let (collection, scope) =
            ShapeRowScope::for_snapshot("open", shapes.iter()).expect("document shape");
        assert_eq!(collection, "orders");
        assert!(
            !scope.removes(&row("open")),
            "the `all` shape still covers it"
        );
    }

    #[test]
    fn a_row_only_this_shape_covers_leaves() {
        let shapes = [
            shape("open", "orders", status_is("open")),
            shape("closed", "orders", status_is("closed")),
            shape("users", "users", Vec::new()),
        ];
        let (_, scope) =
            ShapeRowScope::for_snapshot("open", shapes.iter()).expect("document shape");
        assert!(scope.removes(&row("open")));
        assert!(!scope.removes(&row("closed")), "another shape covers it");
        assert!(
            !scope.removes(&row("archived")),
            "this shape never covered it"
        );
    }

    #[test]
    fn an_undecidable_predicate_removes_nothing() {
        let broken = vec![0xc1];
        let this_broken = [shape("x", "orders", broken.clone())];
        let (_, scope) = ShapeRowScope::for_snapshot("x", this_broken.iter()).expect("document");
        assert!(!scope.removes(&row("open")));

        let other_broken = [
            shape("all", "orders", Vec::new()),
            shape("y", "orders", broken),
        ];
        let (_, scope) = ShapeRowScope::for_snapshot("all", other_broken.iter()).expect("document");
        assert!(!scope.removes(&row("open")));
    }

    #[test]
    fn a_non_document_or_unknown_shape_has_no_scope() {
        let vector = ShapeDefinition {
            shape_id: "v".into(),
            tenant_id: 1,
            shape_type: ShapeType::Vector {
                collection: "orders".into(),
                field_name: None,
            },
            description: String::new(),
            field_filter: Vec::new(),
        };
        assert!(ShapeRowScope::for_snapshot("v", [&vector]).is_none());
        assert!(ShapeRowScope::for_snapshot("missing", [&vector]).is_none());
    }

    #[test]
    fn a_collection_resync_removes_every_row_it_lacks() {
        let scope = ShapeRowScope::whole_collection();
        let open = HashMap::from([("status".to_string(), Value::String("open".into()))]);
        let closed = HashMap::from([("status".to_string(), Value::String("closed".into()))]);
        assert!(scope.removes(&open));
        assert!(scope.removes(&closed));
        assert!(scope.removes(&HashMap::new()));
    }
}
