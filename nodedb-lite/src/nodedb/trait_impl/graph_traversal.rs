// SPDX-License-Identifier: Apache-2.0

//! Directed graph traversal and property-aware shortest paths.

use nodedb_types::{
    error::NodeDbResult,
    filter::EdgeFilter,
    graph::Direction,
    id::NodeId,
    result::{SubGraph, SubGraphNode},
};

use crate::{
    engine::graph::{published::csr_view_for_collection, traversal::DEFAULT_MAX_VISITED},
    error::LiteError,
    nodedb::{NodeDbLite, convert::loro_row_fields},
    storage::engine::StorageEngine,
};

use super::graph_walk::{WalkParams, walk};

impl<S: StorageEngine> NodeDbLite<S> {
    /// Traverse matching edges in `direction`, preserving their stored orientation.
    ///
    /// Edge caches reject more than 100,000 physical edges or 64 MiB identity and property bytes.
    pub(super) async fn graph_traverse_impl(
        &self,
        collection: &str,
        start: &NodeId,
        depth: u8,
        direction: Direction,
        edge_filter: Option<&EdgeFilter>,
    ) -> NodeDbResult<SubGraph> {
        let crdt = crate::engine::crdt::crdt_view_for_collection(&self.crdt, collection)?;
        let Some(csr) = csr_view_for_collection(&self.csr, collection)? else {
            return Ok(SubGraph {
                nodes: Vec::new(),
                edges: Vec::new(),
            });
        };
        let zero_without_edges = {
            let Some(start_id) = csr.node_id_raw(start.as_str()) else {
                return Ok(SubGraph {
                    nodes: Vec::new(),
                    edges: Vec::new(),
                });
            };
            depth == 0
                && !csr.iter_out_edges_raw(start_id).any(|(label, dst)| {
                    dst == start_id
                        && edge_filter.is_none_or(|filter| {
                            filter.labels.is_empty()
                                || filter
                                    .labels
                                    .iter()
                                    .any(|name| name == csr.label_name(label))
                        })
                })
        };
        if zero_without_edges {
            let properties = crdt
                .read("__nodes", start.as_str())
                .map(|row| loro_row_fields(&row))
                .transpose()?
                .unwrap_or_default();
            return Ok(SubGraph {
                nodes: vec![SubGraphNode {
                    id: start.clone(),
                    depth: 0,
                    properties,
                }],
                edges: Vec::new(),
            });
        }
        let result = walk(
            &csr,
            &crdt,
            WalkParams {
                collection,
                start: start.as_str(),
                depth,
                direction,
                filter: edge_filter,
                destination: None,
                staged: None,
            },
        )?;
        let nodes = result
            .nodes
            .iter()
            .map(|(name, depth)| {
                Ok(SubGraphNode {
                    id: NodeId::from_validated(name.clone()),
                    depth: *depth,
                    properties: crdt
                        .read("__nodes", name)
                        .map(|row| loro_row_fields(&row))
                        .transpose()?
                        .unwrap_or_default(),
                })
            })
            .collect::<Result<Vec<_>, LiteError>>()?;
        Ok(SubGraph {
            nodes,
            edges: result.edges,
        })
    }

    /// Find an outgoing path with every requested label and property predicate.
    pub(super) async fn graph_shortest_path_impl(
        &self,
        collection: &str,
        from: &NodeId,
        to: &NodeId,
        max_depth: u8,
        edge_filter: Option<&EdgeFilter>,
    ) -> NodeDbResult<Option<Vec<NodeId>>> {
        let crdt = crate::engine::crdt::crdt_view_for_collection(&self.crdt, collection)?;
        let Some(csr) = csr_view_for_collection(&self.csr, collection)? else {
            return Ok(None);
        };
        if !has_properties(edge_filter) {
            let labels: Vec<&str> = edge_filter
                .map(|filter| filter.labels.iter().map(String::as_str).collect())
                .unwrap_or_default();
            let path = csr.shortest_path(
                nodedb_graph::ShortestPathParams {
                    src: from.as_str(),
                    dst: to.as_str(),
                    label_filter: &labels,
                    max_depth: max_depth as usize,
                    max_visited: DEFAULT_MAX_VISITED,
                    frontier_bitmap: None,
                },
                None,
            );
            return Ok(path.map(|path| path.into_iter().map(NodeId::from_validated).collect()));
        }
        if !csr.contains_node(from.as_str()) || !csr.contains_node(to.as_str()) {
            return Ok(None);
        }
        if from == to {
            return Ok(Some(vec![from.clone()]));
        }
        if max_depth == 0 {
            return Ok(None);
        }
        let result = walk(
            &csr,
            &crdt,
            WalkParams {
                collection,
                start: from.as_str(),
                depth: max_depth,
                direction: Direction::Out,
                filter: edge_filter,
                destination: Some(to.as_str()),
                staged: None,
            },
        )?;
        if !result.nodes.iter().any(|(node, _)| node == to.as_str()) {
            return Ok(None);
        }
        let mut path = vec![to.as_str().to_owned()];
        let mut current = to.as_str();
        while current != from.as_str() {
            let Some(parent) = result.parents.get(current) else {
                return Ok(None);
            };
            path.push(parent.clone());
            current = parent;
        }
        path.reverse();
        Ok(Some(path.into_iter().map(NodeId::from_validated).collect()))
    }
}

fn has_properties(filter: Option<&EdgeFilter>) -> bool {
    filter.is_some_and(|filter| !filter.property_filters.is_empty())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::PagedbStorageMem;
    use nodedb_client::NodeDbGraph;
    use nodedb_types::{Document, Value, filter::MetadataFilter};
    use std::sync::Arc;

    fn node(id: &str) -> NodeId {
        NodeId::try_new(id).unwrap()
    }
    fn props(score: i64) -> Document {
        let mut doc = Document::new("properties");
        doc.set("score", Value::Integer(score));
        doc.set("active", Value::Bool(true));
        doc
    }
    fn score_filter() -> EdgeFilter {
        EdgeFilter {
            labels: vec!["LINK".into(), "NEXT".into()],
            property_filters: vec![
                MetadataFilter::Gt {
                    field: "score".into(),
                    value: Value::Float(5.0),
                },
                MetadataFilter::and(vec![
                    MetadataFilter::eq("active", true),
                    MetadataFilter::Not(Box::new(MetadataFilter::eq("missing", "present"))),
                ]),
            ],
        }
    }

    /// A database whose `graph` holds the SQL edges `a->b` and `a->empty`,
    /// each with the properties of `props(9)` and `sql_only: true`.
    async fn open_sql_graph() -> Arc<NodeDbLite<PagedbStorageMem>> {
        use crate::query::graph_ops::edges::{EdgePutArgs, edge_put};

        let db = NodeDbLite::open(PagedbStorageMem::open_in_memory().await.unwrap())
            .await
            .unwrap();
        for dst in ["b", "empty"] {
            let mut fields = props(9).fields;
            fields.insert("sql_only".into(), Value::Bool(true));
            let properties = zerompk::to_msgpack_vec(&Value::Object(fields)).unwrap();
            edge_put(
                db.edge_unit_handles(),
                EdgePutArgs {
                    collection: "graph",
                    src_id: "a",
                    label: "LINK",
                    dst_id: dst,
                    edge_id: "",
                    properties: &properties,
                    valid_from_ms: None,
                    valid_until_ms: None,
                },
            )
            .await
            .unwrap();
        }
        db
    }

    /// A SQL edge and an API edge with one identity are one edge. The last
    /// write sets its properties.
    #[tokio::test]
    async fn sql_and_api_writes_of_one_edge_share_its_row() {
        let db = open_sql_graph().await;
        let filter = score_filter();
        let sql = db
            .graph_traverse("graph", &node("a"), 1, Direction::Out, Some(&filter))
            .await
            .unwrap();
        assert_eq!(sql.edges.len(), 2);
        assert!(
            sql.edges
                .iter()
                .all(|edge| edge.properties.get("sql_only") == Some(&Value::Bool(true)))
        );

        db.graph_insert_edge("graph", &node("a"), &node("empty"), "LINK", None)
            .await
            .unwrap();
        let filtered = db
            .graph_traverse("graph", &node("a"), 1, Direction::Out, Some(&filter))
            .await
            .unwrap();
        assert_eq!(filtered.edges.len(), 1);
        assert_eq!(
            filtered.edges[0].properties.get("sql_only"),
            Some(&Value::Bool(true))
        );
        let unfiltered = db
            .graph_traverse("graph", &node("a"), 1, Direction::Out, None)
            .await
            .unwrap();
        assert_eq!(unfiltered.edges.len(), 2, "one edge per identity");
        db.graph_insert_edge("graph", &node("a"), &node("b"), "LINK", Some(props(10)))
            .await
            .unwrap();
        let crdt = db
            .graph_traverse("graph", &node("a"), 1, Direction::Out, Some(&filter))
            .await
            .unwrap();
        assert_eq!(
            crdt.edges[0].properties.get("score"),
            Some(&Value::Integer(10))
        );
        assert!(!crdt.edges[0].properties.contains_key("sql_only"));
        let empty = db
            .graph_traverse("graph", &node("a"), 1, Direction::Out, None)
            .await
            .unwrap();
        let empty_edge = empty
            .edges
            .iter()
            .find(|edge| edge.to.as_str() == "empty")
            .unwrap();
        assert!(empty_edge.properties.is_empty());
        let filtered = db
            .graph_traverse("graph", &node("a"), 1, Direction::Out, Some(&filter))
            .await
            .unwrap();
        assert_eq!(filtered.edges.len(), 1);
        assert_eq!(filtered.edges[0].to.as_str(), "b");
    }

    #[tokio::test]
    async fn parallel_edges_insert_traverse_and_delete_independently() {
        let db = NodeDbLite::open(PagedbStorageMem::open_in_memory().await.unwrap())
            .await
            .unwrap();
        let e1 = db
            .graph_insert_edge_with_id(
                "graph",
                &node("a"),
                &node("b"),
                "LINK",
                "e1",
                Some(props(6)),
            )
            .await
            .unwrap();
        let e2 = db
            .graph_insert_edge_with_id(
                "graph",
                &node("a"),
                &node("b"),
                "LINK",
                "e2",
                Some(props(9)),
            )
            .await
            .unwrap();
        assert_ne!(e1, e2);

        let all = db
            .graph_traverse("graph", &node("a"), 1, Direction::Out, None)
            .await
            .unwrap();
        assert_eq!(all.edges.len(), 2);

        let filter = score_filter();
        let high = db
            .graph_traverse("graph", &node("a"), 1, Direction::Out, Some(&filter))
            .await
            .unwrap();
        assert_eq!(high.edges.len(), 2);

        db.graph_delete_edge("graph", &e1).await.unwrap();
        let remaining = db
            .graph_traverse("graph", &node("a"), 1, Direction::Out, None)
            .await
            .unwrap();
        assert_eq!(remaining.edges.len(), 1);
        assert_eq!(remaining.edges[0].id, e2);
        assert_eq!(
            remaining.edges[0].properties.get("score"),
            Some(&Value::Integer(9))
        );
    }
}
