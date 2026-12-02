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

/// The `EdgeId` of a `(from, to, edge_type)` insert.
///
/// An edge is identified by `(from, to, edge_type)` alone, as on Origin. A
/// second insert with the same triple writes a new version of the same edge
/// and replaces its properties. It never adds a parallel edge. So `seq` is
/// always `0`, and the single-edge and batch paths both use
/// `EdgeId::try_first`.
pub(crate) fn edge_id_for(from: &NodeId, to: &NodeId, edge_type: &str) -> NodeDbResult<EdgeId> {
    EdgeId::try_first(from.clone(), to.clone(), edge_type).map_err(|e| {
        NodeDbError::storage(format!("edge_store: invalid edge label '{edge_type}': {e}"))
    })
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
