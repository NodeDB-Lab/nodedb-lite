// SPDX-License-Identifier: BUSL-1.1

//! The stored form of a local-only document: one row per document.
//!
//! A row holds the document's current value and nothing else. Scalars keep
//! their `nodedb_types::Value` form. Nested containers keep their kind, so a
//! block list reloads as a movable list and list edits keep working.

use loro::{Container, LoroDoc, LoroList, LoroMap, LoroMovableList, LoroText, ValueOrContainer};
use nodedb_crdt::CrdtState;
use nodedb_crdt::state::RowImage;
use nodedb_types::value::Value;

use crate::error::LiteError;

use super::types::{CrdtEngine, LOCAL_COLLECTION_KEY, LOCAL_LAMPORT_KEY, LOCAL_ROW_KEY};

/// One stored node of a document: a scalar or a nested container.
#[derive(Debug, Clone, PartialEq, zerompk::ToMessagePack, zerompk::FromMessagePack)]
pub(crate) enum StoredNode {
    /// A scalar value.
    Scalar { value: Value },
    /// A map container, in key order.
    Map { entries: Vec<(String, StoredNode)> },
    /// A list container.
    List { items: Vec<StoredNode> },
    /// A movable list container.
    MovableList { items: Vec<StoredNode> },
    /// A text container's string.
    Text { text: String },
    /// A counter container's value.
    Counter { value: f64 },
}

/// Encode one stored node.
pub(crate) fn encode_node(node: &StoredNode) -> Result<Vec<u8>, LiteError> {
    zerompk::to_msgpack_vec(node).map_err(|error| LiteError::Serialization {
        detail: format!("local-only document row: {error}"),
    })
}

/// Decode one stored node. `key` names the row in the error.
pub(crate) fn decode_node(key: &[u8], bytes: &[u8]) -> Result<StoredNode, LiteError> {
    zerompk::from_msgpack(bytes).map_err(|error| LiteError::Corrupted {
        detail: format!(
            "local-only document row '{}' failed to decode: {error}. \
             It has been left in place",
            String::from_utf8_lossy(key)
        ),
    })
}

/// Storage key of the marker of `collection`.
pub(crate) fn local_collection_key(collection: &str) -> Vec<u8> {
    let mut key = Vec::with_capacity(LOCAL_COLLECTION_KEY.len() + collection.len());
    key.extend_from_slice(LOCAL_COLLECTION_KEY);
    key.extend_from_slice(collection.as_bytes());
    key
}

/// Prefix shared by every collection marker.
pub(crate) fn local_collection_prefix() -> &'static [u8] {
    LOCAL_COLLECTION_KEY
}

/// The collection a marker key names. `None` for a key without the prefix
/// or with a name that is not UTF-8. An empty name is a valid collection.
pub(crate) fn collection_from_marker(key: &[u8]) -> Option<&str> {
    std::str::from_utf8(key.strip_prefix(LOCAL_COLLECTION_KEY)?).ok()
}

/// Storage key of the Lamport floor of `collection`.
pub(crate) fn local_lamport_key(collection: &str) -> Vec<u8> {
    let mut key = Vec::with_capacity(LOCAL_LAMPORT_KEY.len() + collection.len());
    key.extend_from_slice(LOCAL_LAMPORT_KEY);
    key.extend_from_slice(collection.as_bytes());
    key
}

/// Prefix shared by every Lamport floor.
pub(crate) fn local_lamport_prefix() -> &'static [u8] {
    LOCAL_LAMPORT_KEY
}

/// The collection a Lamport floor key names. `None` for a malformed key.
pub(crate) fn collection_from_lamport_key(key: &[u8]) -> Option<&str> {
    std::str::from_utf8(key.strip_prefix(LOCAL_LAMPORT_KEY)?).ok()
}

/// Storage key of row `doc_id` of `collection`.
pub(crate) fn local_row_key(collection: &str, doc_id: &str) -> Result<Vec<u8>, LiteError> {
    let mut key = local_row_prefix_for(collection)?;
    key.extend_from_slice(doc_id.as_bytes());
    Ok(key)
}

/// Prefix shared by every row of `collection`.
pub(crate) fn local_row_prefix_for(collection: &str) -> Result<Vec<u8>, LiteError> {
    let length = u32::try_from(collection.len()).map_err(|_| LiteError::BadRequest {
        detail: format!(
            "collection name of {} bytes exceeds the local-only row key limit. Use a shorter name",
            collection.len()
        ),
    })?;
    let mut key = Vec::with_capacity(LOCAL_ROW_KEY.len() + 4 + collection.len());
    key.extend_from_slice(LOCAL_ROW_KEY);
    key.extend_from_slice(&length.to_be_bytes());
    key.extend_from_slice(collection.as_bytes());
    Ok(key)
}

/// Prefix shared by every row of every collection.
pub(crate) fn local_row_prefix() -> &'static [u8] {
    LOCAL_ROW_KEY
}

/// The `(collection, doc_id)` a row key names. `None` for a malformed key.
pub(crate) fn row_from_key(key: &[u8]) -> Option<(&str, &str)> {
    let rest = key.strip_prefix(LOCAL_ROW_KEY)?;
    let (length, rest) = rest.split_first_chunk::<4>()?;
    let length = usize::try_from(u32::from_be_bytes(*length)).ok()?;
    if rest.len() < length {
        return None;
    }
    let (collection, doc_id) = rest.split_at(length);
    Some((
        std::str::from_utf8(collection).ok()?,
        std::str::from_utf8(doc_id).ok()?,
    ))
}

/// How one row of a live document reads for storage.
pub(super) enum RowShape {
    /// The row is absent.
    Absent,
    /// The row reads as a node without nested containers.
    Flat(StoredNode),
    /// The row holds nested containers, so it must be read structurally.
    Nested,
}

/// Read row `doc_id` of `collection` from `state` without a structural copy.
pub(super) fn flat_row(
    state: &CrdtState,
    collection: &str,
    doc_id: &str,
) -> Result<RowShape, LiteError> {
    match state.row_image(collection, doc_id) {
        Ok(RowImage::Absent) => Ok(RowShape::Absent),
        Ok(RowImage::Value(value)) => Ok(RowShape::Flat(StoredNode::Scalar {
            value: loro_to_value(&value)?,
        })),
        Ok(RowImage::Fields(fields)) => {
            let nested = match state.read_row(collection, doc_id) {
                Some(loro::LoroValue::Map(map)) => map
                    .iter()
                    .any(|(_, value)| matches!(value, loro::LoroValue::Container(_))),
                _ => false,
            };
            if nested {
                return Ok(RowShape::Nested);
            }
            let mut entries = Vec::with_capacity(fields.len());
            for (name, value) in fields {
                entries.push((
                    name,
                    StoredNode::Scalar {
                        value: loro_to_value(&value)?,
                    },
                ));
            }
            Ok(RowShape::Flat(StoredNode::Map { entries }))
        }
        Err(nodedb_crdt::CrdtError::NonMapRowValue { .. }) => Ok(RowShape::Nested),
        Err(error) => Err(LiteError::crdt("local-only row read", error)),
    }
}

/// A structural copy of `state` for reading nested rows.
pub(super) fn structural_copy(collection: &str, state: &CrdtState) -> Result<LoroDoc, LiteError> {
    let snapshot = state
        .export_snapshot()
        .map_err(|e| LiteError::crdt(&format!("local-only copy of '{collection}'"), e))?;
    let doc = LoroDoc::new();
    doc.import(&snapshot).map_err(|error| LiteError::Storage {
        detail: format!("local-only copy of '{collection}' failed to load: {error}"),
    })?;
    Ok(doc)
}

/// Read row `doc_id` of `collection` from a structural copy.
pub(super) fn nested_row(
    doc: &LoroDoc,
    collection: &str,
    doc_id: &str,
) -> Result<Option<StoredNode>, LiteError> {
    doc.get_map(collection)
        .get(doc_id)
        .map(|row| node_from(collection, row))
        .transpose()
}

fn node_from(collection: &str, value: ValueOrContainer) -> Result<StoredNode, LiteError> {
    match value {
        ValueOrContainer::Value(value) => Ok(StoredNode::Scalar {
            value: loro_to_value(&value)?,
        }),
        ValueOrContainer::Container(Container::Map(map)) => {
            let mut keys: Vec<String> = map.keys().map(|key| key.to_string()).collect();
            keys.sort();
            let mut entries = Vec::with_capacity(keys.len());
            for key in keys {
                if let Some(child) = map.get(&key) {
                    entries.push((key, node_from(collection, child)?));
                }
            }
            Ok(StoredNode::Map { entries })
        }
        ValueOrContainer::Container(Container::List(list)) => Ok(StoredNode::List {
            items: (0..list.len())
                .filter_map(|index| list.get(index))
                .map(|child| node_from(collection, child))
                .collect::<Result<_, _>>()?,
        }),
        ValueOrContainer::Container(Container::MovableList(list)) => Ok(StoredNode::MovableList {
            items: (0..list.len())
                .filter_map(|index| list.get(index))
                .map(|child| node_from(collection, child))
                .collect::<Result<_, _>>()?,
        }),
        ValueOrContainer::Container(Container::Text(text)) => Ok(StoredNode::Text {
            text: text.to_string(),
        }),
        ValueOrContainer::Container(Container::Counter(counter)) => Ok(StoredNode::Counter {
            value: counter.get_value(),
        }),
        ValueOrContainer::Container(other) => Err(LiteError::Unsupported {
            detail: format!(
                "collection '{collection}' holds a {:?} container, and local-only mode \
                 cannot store it. Open the database with sync_enabled = true",
                other.get_type()
            ),
        }),
    }
}

/// Build `collection`'s document from stored rows, under `peer_id`.
///
/// The document holds only the current values. It has no history and no
/// deleted keys.
pub(crate) fn build_state(
    peer_id: u64,
    collection: &str,
    rows: &[(String, StoredNode)],
) -> Result<CrdtState, LiteError> {
    let doc = LoroDoc::new();
    doc.set_peer_id(peer_id)
        .map_err(|error| loro_error(collection, error))?;
    let root = doc.get_map(collection);
    for (doc_id, node) in rows {
        insert_into_map(collection, &root, doc_id, node)?;
    }
    doc.commit();
    let snapshot = doc
        .export(loro::ExportMode::Snapshot)
        .map_err(|error| LiteError::Storage {
            detail: format!("local-only document '{collection}' failed to export: {error}"),
        })?;
    CrdtState::from_local_snapshot(peer_id, &snapshot)
        .map_err(|e| LiteError::crdt(&format!("local-only document '{collection}'"), e))
}

pub(super) fn loro_error(collection: &str, error: loro::LoroError) -> LiteError {
    LiteError::Storage {
        detail: format!("local-only document '{collection}' failed to build: {error}"),
    }
}

pub(super) fn insert_into_map(
    collection: &str,
    map: &LoroMap,
    key: &str,
    node: &StoredNode,
) -> Result<(), LiteError> {
    let fail = |error| loro_error(collection, error);
    match node {
        StoredNode::Scalar { value } => map.insert(key, value_to_loro(value)?).map_err(fail),
        StoredNode::Map { entries } => {
            let child = map.insert_container(key, LoroMap::new()).map_err(fail)?;
            for (name, entry) in entries {
                insert_into_map(collection, &child, name, entry)?;
            }
            Ok(())
        }
        StoredNode::List { items } => {
            let child = map.insert_container(key, LoroList::new()).map_err(fail)?;
            fill_list(collection, &child, items)
        }
        StoredNode::MovableList { items } => {
            let child = map
                .insert_container(key, LoroMovableList::new())
                .map_err(fail)?;
            fill_list(collection, &child, items)
        }
        StoredNode::Text { text } => {
            let child = map.insert_container(key, LoroText::new()).map_err(fail)?;
            child.insert(0, text).map_err(fail)
        }
        StoredNode::Counter { value } => {
            let child = map
                .insert_container(key, loro::LoroCounter::new())
                .map_err(fail)?;
            child.increment(*value).map_err(fail)
        }
    }
}

/// The insert operations a list and a movable list share.
trait ListSink {
    fn insert_value(&self, index: usize, value: loro::LoroValue) -> loro::LoroResult<()>;
    fn insert_child<C: loro::ContainerTrait>(&self, index: usize, child: C) -> loro::LoroResult<C>;
}

impl ListSink for LoroList {
    fn insert_value(&self, index: usize, value: loro::LoroValue) -> loro::LoroResult<()> {
        self.insert(index, value)
    }
    fn insert_child<C: loro::ContainerTrait>(&self, index: usize, child: C) -> loro::LoroResult<C> {
        self.insert_container(index, child)
    }
}

impl ListSink for LoroMovableList {
    fn insert_value(&self, index: usize, value: loro::LoroValue) -> loro::LoroResult<()> {
        self.insert(index, value)
    }
    fn insert_child<C: loro::ContainerTrait>(&self, index: usize, child: C) -> loro::LoroResult<C> {
        self.insert_container(index, child)
    }
}

fn fill_list(
    collection: &str,
    list: &impl ListSink,
    items: &[StoredNode],
) -> Result<(), LiteError> {
    let fail = |error| loro_error(collection, error);
    for (index, item) in items.iter().enumerate() {
        match item {
            StoredNode::Scalar { value } => {
                list.insert_value(index, value_to_loro(value)?)
                    .map_err(fail)?;
            }
            StoredNode::Map { entries } => {
                let child = list.insert_child(index, LoroMap::new()).map_err(fail)?;
                for (name, entry) in entries {
                    insert_into_map(collection, &child, name, entry)?;
                }
            }
            StoredNode::List { items } => {
                let child = list.insert_child(index, LoroList::new()).map_err(fail)?;
                fill_list(collection, &child, items)?;
            }
            StoredNode::MovableList { items } => {
                let child = list
                    .insert_child(index, LoroMovableList::new())
                    .map_err(fail)?;
                fill_list(collection, &child, items)?;
            }
            StoredNode::Text { text } => {
                let child = list.insert_child(index, LoroText::new()).map_err(fail)?;
                child.insert(0, text).map_err(fail)?;
            }
            StoredNode::Counter { value } => {
                let child = list
                    .insert_child(index, loro::LoroCounter::new())
                    .map_err(fail)?;
                child.increment(*value).map_err(fail)?;
            }
        }
    }
    Ok(())
}

fn loro_to_value(value: &loro::LoroValue) -> Result<Value, LiteError> {
    nodedb_crdt::loro_value::loro_to_value(value).map_err(LiteError::from)
}

fn value_to_loro(value: &Value) -> Result<loro::LoroValue, LiteError> {
    nodedb_crdt::loro_value::value_to_loro(value).map_err(LiteError::from)
}

impl CrdtEngine {
    /// Every row of `collection` in `state` as a stored node, in id order.
    pub(crate) fn stored_rows(
        collection: &str,
        state: &CrdtState,
    ) -> Result<Vec<(String, StoredNode)>, LiteError> {
        let mut ids = state.row_ids(collection);
        ids.sort();
        let mut copy = None;
        let mut rows = Vec::with_capacity(ids.len());
        for id in ids {
            let node = match flat_row(state, collection, &id)? {
                RowShape::Absent => None,
                RowShape::Flat(node) => Some(node),
                RowShape::Nested => {
                    let doc = match copy.take() {
                        Some(doc) => doc,
                        None => structural_copy(collection, state)?,
                    };
                    let node = nested_row(&doc, collection, &id)?;
                    copy = Some(doc);
                    node
                }
            };
            if let Some(node) = node {
                rows.push((id, node));
            }
        }
        Ok(rows)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use loro::LoroValue;

    #[test]
    fn row_keys_round_trip() {
        let key = local_row_key("my:coll", "doc:1").unwrap();
        assert_eq!(row_from_key(&key), Some(("my:coll", "doc:1")));
        assert!(key.starts_with(&local_row_prefix_for("my:coll").unwrap()));
        assert!(!key.starts_with(&local_row_prefix_for("my").unwrap()));
        let marker = local_collection_key("my:coll");
        assert_eq!(collection_from_marker(&marker), Some("my:coll"));
        assert_eq!(row_from_key(b"local_row:\x00"), None);
    }

    /// An empty collection name and an empty document id are valid names.
    #[test]
    fn empty_names_round_trip() {
        let key = local_row_key("", "doc6").unwrap();
        assert_eq!(row_from_key(&key), Some(("", "doc6")));
        let key = local_row_key("c", "").unwrap();
        assert_eq!(row_from_key(&key), Some(("c", "")));
        assert_eq!(collection_from_marker(&local_collection_key("")), Some(""));
        assert_eq!(
            collection_from_lamport_key(&local_lamport_key("")),
            Some("")
        );
    }

    #[test]
    fn rows_rebuild_into_an_equal_document() {
        let state = CrdtState::new(5).unwrap();
        state
            .upsert(
                "pages",
                "p1",
                &[("title", LoroValue::String("Draft".into()))],
            )
            .unwrap();
        state
            .list_insert_fields(
                "pages",
                "p1",
                "blocks",
                0,
                &[("text".into(), LoroValue::String("b0".into()))],
            )
            .unwrap();
        state
            .upsert("pages", "p2", &[("n", LoroValue::I64(7))])
            .unwrap();
        let rows = CrdtEngine::stored_rows("pages", &state).unwrap();
        assert_eq!(rows.len(), 2);
        let encoded: Vec<_> = rows
            .iter()
            .map(|(id, node)| (id.clone(), encode_node(node).unwrap()))
            .collect();
        let decoded: Vec<_> = encoded
            .iter()
            .map(|(id, bytes)| (id.clone(), decode_node(id.as_bytes(), bytes).unwrap()))
            .collect();
        assert_eq!(decoded, rows);

        let rebuilt = build_state(5, "pages", &decoded).unwrap();
        for id in ["p1", "p2"] {
            assert_eq!(
                rebuilt.read_row_deep("pages", id),
                state.read_row_deep("pages", id)
            );
        }
        assert_eq!(rebuilt.list_length("pages", "p1", "blocks").unwrap(), 1);
        rebuilt
            .list_insert_fields(
                "pages",
                "p1",
                "blocks",
                1,
                &[("text".into(), LoroValue::String("b1".into()))],
            )
            .unwrap();
        assert_eq!(rebuilt.list_length("pages", "p1", "blocks").unwrap(), 2);
    }
}
