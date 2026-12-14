// SPDX-License-Identifier: BUSL-1.1

//! Stored document tree node, encoding, size accounting, and Loro value views.

use loro::{ContainerID, ContainerType, LoroValue};
use nodedb_types::value::Value;

use crate::error::LiteError;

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

impl StoredNode {
    /// Deterministic heap + inline byte estimate for this node subtree.
    pub(crate) fn estimated_bytes(&self) -> usize {
        std::mem::size_of::<Self>().saturating_add(self.heap_bytes())
    }

    fn heap_bytes(&self) -> usize {
        match self {
            Self::Scalar { value } => value_heap_bytes(value),
            Self::Map { entries } => entries.iter().fold(
                entries
                    .len()
                    .saturating_mul(std::mem::size_of::<(String, Self)>()),
                |acc, (k, v)| acc.saturating_add(k.len()).saturating_add(v.heap_bytes()),
            ),
            Self::List { items } | Self::MovableList { items } => items.iter().fold(
                items.len().saturating_mul(std::mem::size_of::<Self>()),
                |acc, item| acc.saturating_add(item.heap_bytes()),
            ),
            Self::Text { text } => text.len(),
            Self::Counter { .. } => 0,
        }
    }

    /// Shallow Loro view matching `CrdtState::read_row`.
    pub(crate) fn to_loro_shallow(&self) -> Result<LoroValue, LiteError> {
        match self {
            Self::Scalar { value } => value_to_loro(value),
            Self::Map { entries } => {
                let mut map = Vec::with_capacity(entries.len());
                for (index, (key, child)) in entries.iter().enumerate() {
                    let val = match child {
                        Self::Scalar { value } => value_to_loro(value)?,
                        other => LoroValue::Container(ContainerID::Normal {
                            peer: 0,
                            counter: index as i32,
                            container_type: other.container_type(),
                        }),
                    };
                    map.push((key.clone(), val));
                }
                Ok(LoroValue::Map(map.into_iter().collect()))
            }
            Self::List { items } => {
                let mut out = Vec::with_capacity(items.len());
                for (index, item) in items.iter().enumerate() {
                    let val = match item {
                        Self::Scalar { value } => value_to_loro(value)?,
                        other => LoroValue::Container(ContainerID::Normal {
                            peer: 0,
                            counter: index as i32,
                            container_type: other.container_type(),
                        }),
                    };
                    out.push(val);
                }
                Ok(LoroValue::List(out.into()))
            }
            Self::MovableList { .. } | Self::Text { .. } | Self::Counter { .. } => {
                Ok(LoroValue::Null)
            }
        }
    }

    /// Deep Loro view matching `CrdtState::read_row_deep`.
    pub(crate) fn to_loro_deep(&self) -> Result<LoroValue, LiteError> {
        match self {
            Self::Scalar { value } => value_to_loro(value),
            Self::Map { entries } => {
                let mut map = Vec::with_capacity(entries.len());
                for (key, child) in entries {
                    map.push((key.clone(), child.to_loro_deep()?));
                }
                Ok(LoroValue::Map(map.into_iter().collect()))
            }
            Self::List { items } | Self::MovableList { items } => {
                let mut out = Vec::with_capacity(items.len());
                for item in items {
                    out.push(item.to_loro_deep()?);
                }
                Ok(LoroValue::List(out.into()))
            }
            Self::Text { text } => Ok(LoroValue::String(text.as_str().into())),
            Self::Counter { value } => Ok(LoroValue::Double(*value)),
        }
    }

    /// Read a single field from this row matching `CrdtState::read_field`.
    pub(crate) fn read_field(&self, field: &str) -> Result<Option<LoroValue>, LiteError> {
        match self {
            Self::Scalar { value } => value_to_loro(value).map(Some),
            Self::Map { entries } => match sorted_map_get(entries, field) {
                None => Ok(None),
                Some(Self::Scalar { value }) => value_to_loro(value).map(Some),
                Some(node @ (Self::Map { .. } | Self::List { .. })) => {
                    node.to_loro_shallow().map(Some)
                }
                Some(Self::MovableList { .. } | Self::Text { .. } | Self::Counter { .. }) => {
                    Ok(Some(LoroValue::Null))
                }
            },
            _ => Ok(None),
        }
    }

    fn container_type(&self) -> ContainerType {
        match self {
            Self::Map { .. } | Self::Scalar { .. } => ContainerType::Map,
            Self::List { .. } => ContainerType::List,
            Self::MovableList { .. } => ContainerType::MovableList,
            Self::Text { .. } => ContainerType::Text,
            Self::Counter { .. } => ContainerType::Counter,
        }
    }
}

/// Ensure every `StoredNode::Map` in `node` has its `entries` sorted by key.
pub(super) fn normalize_sorted_maps(node: &mut StoredNode) {
    match node {
        StoredNode::Map { entries } => {
            if !entries.is_sorted_by_key(|(k, _)| k.as_str()) {
                entries.sort_by(|(a, _), (b, _)| a.cmp(b));
            }
            for (_, child) in entries {
                normalize_sorted_maps(child);
            }
        }
        StoredNode::List { items } | StoredNode::MovableList { items } => {
            for item in items {
                normalize_sorted_maps(item);
            }
        }
        StoredNode::Scalar { .. } | StoredNode::Text { .. } | StoredNode::Counter { .. } => {}
    }
}

pub(crate) fn sorted_map_get<'a>(
    entries: &'a [(String, StoredNode)],
    key: &str,
) -> Option<&'a StoredNode> {
    entries
        .binary_search_by(|(k, _)| k.as_str().cmp(key))
        .ok()
        .map(|idx| &entries[idx].1)
}

pub(crate) fn sorted_map_get_mut<'a>(
    entries: &'a mut [(String, StoredNode)],
    key: &str,
) -> Option<&'a mut StoredNode> {
    entries
        .binary_search_by(|(k, _)| k.as_str().cmp(key))
        .ok()
        .map(|idx| &mut entries[idx].1)
}

pub(crate) fn sorted_map_upsert(
    entries: &mut Vec<(String, StoredNode)>,
    key: String,
    value: StoredNode,
) {
    match entries.binary_search_by(|(k, _)| k.as_str().cmp(key.as_str())) {
        Ok(idx) => entries[idx].1 = value,
        Err(idx) => entries.insert(idx, (key, value)),
    }
}

pub(crate) fn sorted_map_remove(entries: &mut Vec<(String, StoredNode)>, key: &str) -> bool {
    match entries.binary_search_by(|(k, _)| k.as_str().cmp(key)) {
        Ok(idx) => {
            entries.remove(idx);
            true
        }
        Err(_) => false,
    }
}

/// Encode one stored node.
pub(crate) fn encode_node(node: &StoredNode) -> Result<Vec<u8>, LiteError> {
    zerompk::to_msgpack_vec(node).map_err(|error| LiteError::Serialization {
        detail: format!("local-only document row: {error}"),
    })
}

/// Decode one stored node. `key` names the row in the error.
pub(crate) fn decode_node(key: &[u8], bytes: &[u8]) -> Result<StoredNode, LiteError> {
    let mut node: StoredNode =
        zerompk::from_msgpack(bytes).map_err(|error| LiteError::Corrupted {
            detail: format!(
                "local-only document row '{}' failed to decode: {error}. \
             It has been left in place",
                String::from_utf8_lossy(key)
            ),
        })?;
    normalize_sorted_maps(&mut node);
    Ok(node)
}

pub(crate) fn loro_to_value(value: &LoroValue) -> Result<Value, LiteError> {
    nodedb_crdt::loro_value::loro_to_value(value).map_err(LiteError::from)
}

pub(super) fn value_to_loro(value: &Value) -> Result<LoroValue, LiteError> {
    nodedb_crdt::loro_value::value_to_loro(value).map_err(LiteError::from)
}

fn value_heap_bytes(value: &Value) -> usize {
    match value {
        Value::Null
        | Value::Bool(_)
        | Value::Integer(_)
        | Value::Float(_)
        | Value::DateTime(_)
        | Value::NaiveDateTime(_)
        | Value::Duration(_)
        | Value::Decimal(_) => 0,
        Value::String(s) | Value::Uuid(s) | Value::Ulid(s) | Value::Regex(s) => s.len(),
        Value::Bytes(bytes) => bytes.len(),
        Value::Array(items) | Value::Set(items) => items.iter().fold(
            items.len().saturating_mul(std::mem::size_of::<Value>()),
            |acc, item| acc.saturating_add(value_heap_bytes(item)),
        ),
        Value::Object(map) => map.iter().fold(
            map.len()
                .saturating_mul(std::mem::size_of::<(String, Value)>()),
            |acc, (k, v)| {
                acc.saturating_add(k.len())
                    .saturating_add(value_heap_bytes(v))
            },
        ),
        Value::Range { start, end, .. } => {
            [start, end]
                .into_iter()
                .flatten()
                .fold(0usize, |acc, bound| {
                    acc.saturating_add(std::mem::size_of::<Value>())
                        .saturating_add(value_heap_bytes(bound))
                })
        }
        Value::Record { table, id } => table.len().saturating_add(id.len()),
        Value::Vector(floats) => std::mem::size_of_val(&**floats),
        _ => 0,
    }
}
