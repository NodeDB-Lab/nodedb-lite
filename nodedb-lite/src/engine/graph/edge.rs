// SPDX-License-Identifier: Apache-2.0

//! Shared edge-preparation helpers: `EdgeId` allocation, CRDT field lists,
//! and bitemporal history values.
//!
//! Used by the edge insert and delete units in `nodedb::graph_edges`, which
//! every single-edge and batch write goes through. One edge input therefore
//! always yields the same `EdgeId`, CRDT fields and history payload.

use std::collections::HashMap;

use loro::LoroValue;

use nodedb_types::document::Document;
use nodedb_types::error::{NodeDbError, NodeDbResult};
use nodedb_types::id::{EdgeId, NodeId};
use nodedb_types::value::Value;

use crate::error::LiteError;
use crate::nodedb::convert::value_to_loro;

/// The prefix of every CRDT collection that holds the edge rows of a graph collection.
pub(crate) const EDGE_CRDT_PREFIX: &str = "__edges__";

/// Returns the CRDT collection name for edges belonging to a graph collection.
pub(crate) fn edge_crdt_collection(collection: &str) -> String {
    format!("{EDGE_CRDT_PREFIX}{collection}")
}

/// The `EdgeId` of a `(from, to, edge_type, "")` simple insert.
pub(crate) fn edge_id_for(from: &NodeId, to: &NodeId, edge_type: &str) -> NodeDbResult<EdgeId> {
    edge_id_with_id(from, to, edge_type, "")
}

/// The `EdgeId` of a `(from, to, edge_type, edge_id)` insert.
///
/// An edge is identified by `(from, to, edge_type, edge_id)`, as on Origin.
/// When `edge_id` is empty (`""`), re-inserting the same triple updates that
/// edge in place; distinct non-empty `edge_id` values create parallel edges.
pub(crate) fn edge_id_with_id(
    from: &NodeId,
    to: &NodeId,
    edge_type: &str,
    edge_id: &str,
) -> NodeDbResult<EdgeId> {
    EdgeId::try_with_id(from.clone(), to.clone(), edge_type, edge_id).map_err(|e| {
        if edge_id.is_empty() {
            NodeDbError::storage(format!("edge_store: invalid edge label '{edge_type}': {e}"))
        } else {
            NodeDbError::storage(format!(
                "edge_store: invalid edge '{edge_id}' with label '{edge_type}': {e}"
            ))
        }
    })
}

/// Numeric weight carried by `properties["weight"]`, or `1.0` when absent or
/// non-numeric.
pub(crate) fn edge_weight_of(properties: &Option<Document>) -> f64 {
    properties
        .as_ref()
        .and_then(|doc| doc.fields.get("weight"))
        .and_then(nodedb_graph::property_weight)
        .unwrap_or(1.0)
}

/// Build the CRDT field list for an edge row: `src`, `dst`, `label`, plus
/// any user-supplied properties. A property that does not encode is a
/// `DataException`.
pub(crate) fn edge_crdt_fields<'a>(
    from: &'a NodeId,
    to: &'a NodeId,
    edge_type: &'a str,
    properties: &'a Option<Document>,
) -> Result<Vec<(&'a str, LoroValue)>, LiteError> {
    let mut fields: Vec<(&str, LoroValue)> = vec![
        ("src", LoroValue::String(from.as_str().into())),
        ("dst", LoroValue::String(to.as_str().into())),
        ("label", LoroValue::String(edge_type.into())),
    ];
    if let Some(props) = properties {
        // An edge row lives in its edge collection, which declares no field,
        // so it stores its properties as given.
        for (name, value) in &props.fields {
            fields.push((name.as_str(), value_to_loro(value)?));
        }
    }
    Ok(fields)
}

/// Build the bitemporal history payload for an edge insert: `src`, `dst`,
/// `label`, plus any user-supplied properties, as a `Value::Object`.
pub(crate) fn edge_history_value(
    from: &NodeId,
    to: &NodeId,
    edge_type: &str,
    properties: &Option<Document>,
) -> Value {
    let mut m: HashMap<String, Value> = HashMap::new();
    m.insert("src".to_string(), Value::String(from.as_str().to_string()));
    m.insert("dst".to_string(), Value::String(to.as_str().to_string()));
    m.insert("label".to_string(), Value::String(edge_type.to_string()));
    if let Some(props) = properties {
        for (k, v) in &props.fields {
            m.insert(k.clone(), v.clone());
        }
    }
    Value::Object(m)
}
