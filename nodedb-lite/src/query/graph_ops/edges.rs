// SPDX-License-Identifier: Apache-2.0

//! EdgePut, EdgePutBatch, EdgeDelete, EdgeDeleteBatch handlers.
//!
//! Each handler runs its edges through the edge unit the `NodeDbLite` graph
//! API runs: the same write gates, CSR pass, CRDT unit and history batch.
//! So a SQL edge and an API edge are one edge, and a unit on one path never
//! overwrites a unit on the other.

use nodedb_physical::physical_plan::BatchEdge;
use nodedb_types::document::Document;
use nodedb_types::id::{EdgeId, NodeId};
use nodedb_types::result::QueryResult;
use nodedb_types::value::Value;

use crate::error::LiteError;
use crate::nodedb::graph_edges::{
    EdgeInsert, EdgeUnitHandles, check_edge_count, delete_edges, insert_edges,
};
use crate::query::engine::LiteQueryEngine;
use crate::storage::engine::StorageEngine;

/// The statement name an edge insert's refusals carry, as on Origin.
const INSERT_STATEMENT: &str = "GRAPH INSERT EDGE";

/// The statement name an edge delete's refusals carry, as on Origin.
const DELETE_STATEMENT: &str = "GRAPH DELETE EDGE";

/// One edge of a put: its identity, optional parallel edge identifier, its
/// MessagePack properties, and the valid time it names.
pub struct EdgePutArgs<'a> {
    pub collection: &'a str,
    pub src_id: &'a str,
    pub label: &'a str,
    pub dst_id: &'a str,
    pub edge_id: &'a str,
    pub properties: &'a [u8],
    /// Start of the valid time. `None` makes the edge valid from `i64::MIN`.
    pub valid_from_ms: Option<i64>,
    /// Exclusive end of the valid time. `None` leaves it open.
    pub valid_until_ms: Option<i64>,
}

/// One edge of a delete: `(collection, src, label, dst, edge_id)`.
type EdgeTarget<'a> = (&'a str, &'a str, &'a str, &'a str, &'a str);

impl<S: StorageEngine> LiteQueryEngine<S> {
    /// The edge unit handles of this engine. The owning `NodeDbLite` builds
    /// the same handles for its graph API.
    pub(in crate::query) fn edge_unit_handles(&self) -> EdgeUnitHandles<'_, S> {
        EdgeUnitHandles {
            admission: &self.fts_state,
            permit: None,
            storage: &self.storage,
            crdt: &self.crdt,
            csr: &self.csr,
            csr_published: &self.csr_published,
            csr_state: &self.csr_state,
            engine: self,
            gates: &self.edge_write_gates,
            governor: &self.governor,
        }
    }
}

/// Handle `GraphOp::EdgePut`.
pub(crate) async fn edge_put<S: StorageEngine>(
    handles: EdgeUnitHandles<'_, S>,
    args: EdgePutArgs<'_>,
) -> Result<QueryResult, LiteError> {
    let written = put_edges(handles, std::slice::from_ref(&args)).await?;
    Ok(affected(written, "INSERT"))
}

/// Handle `GraphOp::EdgePutBatch`.
pub(crate) async fn edge_put_batch<S: StorageEngine>(
    handles: EdgeUnitHandles<'_, S>,
    edges: &[BatchEdge],
) -> Result<QueryResult, LiteError> {
    if edges.is_empty() {
        return Ok(QueryResult::empty());
    }
    let args: Vec<EdgePutArgs<'_>> = edges
        .iter()
        .map(|e| EdgePutArgs {
            collection: e.collection.as_str(),
            src_id: &e.src_id,
            label: &e.label,
            dst_id: &e.dst_id,
            edge_id: &e.edge_id,
            properties: &e.properties,
            valid_from_ms: e.valid_from_ms,
            valid_until_ms: e.valid_until_ms,
        })
        .collect();
    let written = put_edges(handles, &args).await?;
    Ok(affected(written, "INSERT"))
}

/// Handle `GraphOp::EdgeDelete`.
pub(crate) async fn edge_delete<S: StorageEngine>(
    handles: EdgeUnitHandles<'_, S>,
    target: EdgeTarget<'_>,
) -> Result<QueryResult, LiteError> {
    let removed = remove_edges(handles, &[target]).await?;
    Ok(affected(removed, "DELETE"))
}

/// Handle `GraphOp::EdgeDeleteBatch`.
pub(crate) async fn edge_delete_batch<S: StorageEngine>(
    handles: EdgeUnitHandles<'_, S>,
    edges: &[BatchEdge],
) -> Result<QueryResult, LiteError> {
    if edges.is_empty() {
        return Ok(QueryResult::empty());
    }
    let targets: Vec<EdgeTarget<'_>> = edges
        .iter()
        .map(|e| {
            (
                e.collection.as_str(),
                e.src_id.as_str(),
                e.label.as_str(),
                e.dst_id.as_str(),
                e.edge_id.as_str(),
            )
        })
        .collect();
    let removed = remove_edges(handles, &targets).await?;
    Ok(affected(removed, "DELETE"))
}

/// Write `edges` as one insert unit. Returns the edges written.
async fn put_edges<S: StorageEngine>(
    handles: EdgeUnitHandles<'_, S>,
    edges: &[EdgePutArgs<'_>],
) -> Result<u64, LiteError> {
    check_edge_count(INSERT_STATEMENT, edges.len())?;
    let nodes: Vec<(NodeId, NodeId)> = edges
        .iter()
        .map(|e| -> Result<(NodeId, NodeId), LiteError> {
            Ok((
                node(INSERT_STATEMENT, e.src_id)?,
                node(INSERT_STATEMENT, e.dst_id)?,
            ))
        })
        .collect::<Result<_, _>>()?;
    let mut groups: Vec<(&str, Vec<EdgeInsert<'_>>)> = Vec::new();
    for (e, (from, to)) in edges.iter().zip(&nodes) {
        let insert = EdgeInsert {
            from,
            to,
            label: e.label,
            edge_id: e.edge_id,
            properties: sql_properties(e)?,
            valid_from_ms: e.valid_from_ms,
            valid_until_ms: e.valid_until_ms,
        };
        group_of(&mut groups, e.collection).push(insert);
    }
    let groups: Vec<(&str, &[EdgeInsert<'_>])> = groups
        .iter()
        .map(|(collection, edges)| (*collection, edges.as_slice()))
        .collect();
    let written = insert_edges(handles, INSERT_STATEMENT, &groups).await?;
    Ok(written.len() as u64)
}

/// Delete `edges` as one delete unit. Returns the edges that were live and
/// are now deleted. An edge named twice counts once.
async fn remove_edges<S: StorageEngine>(
    handles: EdgeUnitHandles<'_, S>,
    edges: &[EdgeTarget<'_>],
) -> Result<u64, LiteError> {
    check_edge_count(DELETE_STATEMENT, edges.len())?;
    let mut groups: Vec<(&str, Vec<EdgeId>)> = Vec::new();
    for &(collection, src, label, dst, edge_id) in edges {
        let id = EdgeId::try_with_id(
            node(DELETE_STATEMENT, src)?,
            node(DELETE_STATEMENT, dst)?,
            label,
            edge_id,
        )
        .map_err(|e| LiteError::BadRequest {
            detail: if edge_id.is_empty() {
                format!(
                    "{DELETE_STATEMENT}: edge label '{}' is refused: {e}",
                    label.escape_debug()
                )
            } else {
                format!(
                    "{DELETE_STATEMENT}: edge '{edge_id}' with label '{}' is refused: {e}",
                    label.escape_debug()
                )
            },
        })?;
        group_of(&mut groups, collection).push(id);
    }
    let groups: Vec<(&str, &[EdgeId])> = groups
        .iter()
        .map(|(collection, ids)| (*collection, ids.as_slice()))
        .collect();
    delete_edges(handles, DELETE_STATEMENT, &groups).await
}

/// The edges of `groups` that name `collection`, created empty the first
/// time it is named. Groups keep the order their collections first appear.
fn group_of<'g, 'a, T>(
    groups: &'g mut Vec<(&'a str, Vec<T>)>,
    collection: &'a str,
) -> &'g mut Vec<T> {
    let at = match groups.iter().position(|(name, _)| *name == collection) {
        Some(at) => at,
        None => {
            groups.push((collection, Vec::new()));
            groups.len() - 1
        }
    };
    &mut groups[at].1
}

/// The node `id` names. An id the node rules refuse is a bad request.
fn node(statement: &str, id: &str) -> Result<NodeId, LiteError> {
    NodeId::try_new(id).map_err(|e| LiteError::BadRequest {
        detail: format!(
            "{statement}: node id '{}' is refused: {e}",
            id.escape_debug()
        ),
    })
}

/// The properties a SQL edge carries as a MessagePack map. Empty bytes, a
/// nil or an empty map carry none.
fn sql_properties(edge: &EdgePutArgs<'_>) -> Result<Option<Document>, LiteError> {
    if edge.properties.is_empty() {
        return Ok(None);
    }
    let refuse = |what: String| LiteError::BadRequest {
        detail: format!(
            "{INSERT_STATEMENT}: properties of edge ({})-[{}]->({}) {what}",
            edge.src_id, edge.label, edge.dst_id
        ),
    };
    match zerompk::from_msgpack::<Value>(edge.properties) {
        Ok(Value::Object(fields)) if fields.is_empty() => Ok(None),
        Ok(Value::Object(fields)) => {
            let mut document = Document::new("");
            document.fields = fields;
            Ok(Some(document))
        }
        Ok(Value::Null) => Ok(None),
        Ok(other) => Err(refuse(format!(
            "must be a map, and they hold a {}",
            other.type_name()
        ))),
        Err(e) => Err(refuse(format!("do not decode as MessagePack: {e}"))),
    }
}

fn affected(rows_affected: u64, command: &str) -> QueryResult {
    QueryResult {
        columns: Vec::new(),
        rows: Vec::new(),
        rows_affected,
        command: Some(command.into()),
    }
}
