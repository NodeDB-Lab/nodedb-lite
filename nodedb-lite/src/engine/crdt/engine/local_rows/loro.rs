// SPDX-License-Identifier: BUSL-1.1

//! Conversion between Loro documents and `StoredNode` rows.

use loro::{Container, LoroDoc, LoroList, LoroMap, LoroMovableList, LoroText, ValueOrContainer};
use nodedb_crdt::CrdtState;
use nodedb_crdt::state::RowImage;

use crate::error::LiteError;

use super::super::types::CrdtEngine;
use super::node::{StoredNode, loro_to_value, normalize_sorted_maps, value_to_loro};

/// How one row of a live document reads for storage.
pub(in crate::engine::crdt::engine) enum RowShape {
    /// The row is absent.
    Absent,
    /// The row reads as a node without nested containers.
    Flat(StoredNode),
    /// The row holds nested containers, so it must be read structurally.
    Nested,
}

/// Read row `doc_id` of `collection` from `state` without a structural copy.
pub(in crate::engine::crdt::engine) fn flat_row(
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
            let mut node = StoredNode::Map { entries };
            normalize_sorted_maps(&mut node);
            Ok(RowShape::Flat(node))
        }
        Err(nodedb_crdt::CrdtError::NonMapRowValue { .. }) => Ok(RowShape::Nested),
        Err(error) => Err(LiteError::crdt("local-only row read", error)),
    }
}

/// A structural copy of `state` for reading nested rows.
pub(in crate::engine::crdt::engine) fn structural_copy(
    collection: &str,
    state: &CrdtState,
) -> Result<LoroDoc, LiteError> {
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
pub(in crate::engine::crdt::engine) fn nested_row(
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

pub(in crate::engine::crdt::engine) fn loro_error(
    collection: &str,
    error: loro::LoroError,
) -> LiteError {
    LiteError::Storage {
        detail: format!("local-only document '{collection}' failed to build: {error}"),
    }
}

pub(in crate::engine::crdt::engine) fn insert_into_map(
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
    use super::super::node::{decode_node, encode_node};
    use super::*;
    use loro::LoroValue;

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
