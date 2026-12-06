// SPDX-License-Identifier: Apache-2.0

//! Hop, Neighbors, NeighborsMulti, Path, Subgraph handlers.

use nodedb_graph::traversal::DEFAULT_MAX_VISITED;
use nodedb_graph::{Direction, GraphTraversalOptions};
use nodedb_types::SurrogateBitmap;
use nodedb_types::result::QueryResult;
use nodedb_types::value::Value;

use crate::engine::graph::index::CsrIndex;
use crate::engine::graph::published::{CsrMap, csr_view_for_collection};
use crate::error::LiteError;

fn node_row(node: &str) -> Vec<Value> {
    vec![Value::String(node.to_string())]
}

fn node_cols() -> Vec<String> {
    vec!["node_id".to_string()]
}

/// Resolve max_visited from options, falling back to DEFAULT_MAX_VISITED.
fn max_visited(options: &GraphTraversalOptions) -> usize {
    if options.max_visited > 0 {
        options.max_visited
    } else {
        DEFAULT_MAX_VISITED
    }
}

/// Parameters of a `GraphOp::Hop` BFS traversal.
pub struct HopSpec<'a> {
    pub start_nodes: &'a [String],
    pub edge_labels: &'a [&'a str],
    pub direction: Direction,
    pub depth: usize,
    pub options: &'a GraphTraversalOptions,
    pub frontier_bitmap: Option<&'a SurrogateBitmap>,
}

/// Parameters of a `GraphOp::Path` shortest-path search.
pub struct PathSpec<'a> {
    pub src: &'a str,
    pub dst: &'a str,
    pub edge_labels: &'a [&'a str],
    pub max_depth: usize,
    pub options: &'a GraphTraversalOptions,
    pub frontier_bitmap: Option<&'a SurrogateBitmap>,
}

/// Handle `GraphOp::Hop` — BFS traversal from start nodes.
#[cfg(test)]
pub fn hop(
    csr_map: &CsrMap,
    collection: &str,
    spec: HopSpec<'_>,
) -> Result<QueryResult, LiteError> {
    let csr = csr_view_for_collection(csr_map, collection)?;
    hop_on(csr.as_deref(), spec)
}

/// Handle `GraphOp::Hop` against an already resolved CSR index.
pub(crate) fn hop_on(csr: Option<&CsrIndex>, spec: HopSpec<'_>) -> Result<QueryResult, LiteError> {
    let HopSpec {
        start_nodes,
        edge_labels,
        direction,
        depth,
        options,
        frontier_bitmap,
    } = spec;
    let Some(csr) = csr else {
        return Ok(QueryResult::empty());
    };

    let starts: Vec<&str> = start_nodes.iter().map(String::as_str).collect();
    let mv = max_visited(options);
    let nodes = csr.traverse_bfs(
        nodedb_graph::BfsParams {
            start_nodes: &starts,
            label_filter: edge_labels,
            direction,
            max_depth: depth,
            max_visited: mv,
            frontier_bitmap,
        },
        None,
    );

    let rows = nodes.iter().map(|n| node_row(n)).collect();
    Ok(QueryResult {
        columns: node_cols(),
        rows,
        rows_affected: 0,
        command: None,
    })
}

/// Handle `GraphOp::Neighbors` — immediate 1-hop neighbors.
pub fn neighbors(
    csr_map: &CsrMap,
    collection: &str,
    node_id: &str,
    edge_labels: &[&str],
    direction: Direction,
) -> Result<QueryResult, LiteError> {
    let csr = csr_view_for_collection(csr_map, collection)?;
    neighbors_on(csr.as_deref(), node_id, edge_labels, direction)
}

/// Handle `GraphOp::Neighbors` against an already resolved CSR index.
pub(crate) fn neighbors_on(
    csr: Option<&CsrIndex>,
    node_id: &str,
    edge_labels: &[&str],
    direction: Direction,
) -> Result<QueryResult, LiteError> {
    let Some(csr) = csr else {
        return Ok(QueryResult::empty());
    };

    let nbrs = csr.neighbors(node_id, edge_labels, direction);
    let columns = vec!["label".to_string(), "neighbor".to_string()];
    let rows = nbrs
        .iter()
        .map(|(lbl, nb)| vec![Value::String(lbl.clone()), Value::String(nb.clone())])
        .collect();
    Ok(QueryResult {
        columns,
        rows,
        rows_affected: 0,
        command: None,
    })
}

/// Handle `GraphOp::NeighborsMulti` — batched 1-hop neighbors lookup.
#[cfg(test)]
pub fn neighbors_multi(
    csr_map: &CsrMap,
    collection: &str,
    node_ids: &[String],
    edge_labels: &[&str],
    direction: Direction,
    max_results: u32,
    with_weights: bool,
) -> Result<QueryResult, LiteError> {
    let csr = csr_view_for_collection(csr_map, collection)?;
    neighbors_multi_on(
        csr.as_deref(),
        node_ids,
        edge_labels,
        direction,
        max_results,
        with_weights,
    )
}

/// Handle `GraphOp::NeighborsMulti` against an already resolved CSR index.
pub(crate) fn neighbors_multi_on(
    csr: Option<&CsrIndex>,
    node_ids: &[String],
    edge_labels: &[&str],
    direction: Direction,
    max_results: u32,
    with_weights: bool,
) -> Result<QueryResult, LiteError> {
    let Some(csr) = csr else {
        return Ok(QueryResult::empty());
    };

    let mut columns = vec![
        "src".to_string(),
        "label".to_string(),
        "neighbor".to_string(),
    ];
    if with_weights {
        columns.push("weight".to_string());
    }
    let cap = if max_results == 0 {
        usize::MAX
    } else {
        max_results as usize
    };

    let mut rows: Vec<Vec<Value>> = Vec::new();
    for node in node_ids {
        if rows.len() >= cap {
            break;
        }
        for (lbl, nb, _eid, weight) in
            csr.neighbor_rows_with_weights(node, edge_labels, direction, None, with_weights)
        {
            if rows.len() >= cap {
                break;
            }
            let mut row = vec![
                Value::String(node.clone()),
                Value::String(lbl),
                Value::String(nb),
            ];
            if with_weights {
                row.push(Value::Float(weight));
            }
            rows.push(row);
        }
    }

    Ok(QueryResult {
        columns,
        rows,
        rows_affected: 0,
        command: None,
    })
}

/// Handle `GraphOp::Path` — shortest path between two nodes.
#[cfg(test)]
pub fn path(
    csr_map: &CsrMap,
    collection: &str,
    spec: PathSpec<'_>,
) -> Result<QueryResult, LiteError> {
    let csr = csr_view_for_collection(csr_map, collection)?;
    path_on(csr.as_deref(), spec)
}

/// Handle `GraphOp::Path` against an already resolved CSR index.
pub(crate) fn path_on(
    csr: Option<&CsrIndex>,
    spec: PathSpec<'_>,
) -> Result<QueryResult, LiteError> {
    let PathSpec {
        src,
        dst,
        edge_labels,
        max_depth,
        options,
        frontier_bitmap,
    } = spec;
    let Some(csr) = csr else {
        return Ok(QueryResult::empty());
    };

    let mv = max_visited(options);
    let maybe_path = csr.shortest_path(
        nodedb_graph::ShortestPathParams {
            src,
            dst,
            label_filter: edge_labels,
            max_depth,
            max_visited: mv,
            frontier_bitmap,
        },
        None,
    );

    let columns = vec!["path".to_string()];
    let rows = match maybe_path {
        None => Vec::new(),
        Some(p) => {
            let path_val = Value::Array(p.into_iter().map(Value::String).collect());
            vec![vec![path_val]]
        }
    };

    Ok(QueryResult {
        columns,
        rows,
        rows_affected: 0,
        command: None,
    })
}

/// Handle `GraphOp::Subgraph` — BFS edge materialization.
#[cfg(test)]
pub fn subgraph(
    csr_map: &CsrMap,
    collection: &str,
    start_nodes: &[String],
    edge_labels: &[&str],
    depth: usize,
    options: &GraphTraversalOptions,
) -> Result<QueryResult, LiteError> {
    let csr = csr_view_for_collection(csr_map, collection)?;
    subgraph_on(csr.as_deref(), start_nodes, edge_labels, depth, options)
}

/// Handle `GraphOp::Subgraph` against an already resolved CSR index.
pub(crate) fn subgraph_on(
    csr: Option<&CsrIndex>,
    start_nodes: &[String],
    edge_labels: &[&str],
    depth: usize,
    options: &GraphTraversalOptions,
) -> Result<QueryResult, LiteError> {
    let Some(csr) = csr else {
        return Ok(QueryResult::empty());
    };

    let starts: Vec<&str> = start_nodes.iter().map(String::as_str).collect();
    let mv = max_visited(options);
    let edges = csr.subgraph(&starts, edge_labels, Direction::Out, depth, mv, None);

    let columns = vec!["src".to_string(), "label".to_string(), "dst".to_string()];
    let rows = edges
        .into_iter()
        .map(|(s, l, d)| vec![Value::String(s), Value::String(l), Value::String(d)])
        .collect();

    Ok(QueryResult {
        columns,
        rows,
        rows_affected: 0,
        command: None,
    })
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::{Arc, Mutex};

    use super::*;

    fn make_csr_map_with_graph() -> CsrMap {
        let mut csr = CsrIndex::new(crate::query::graph_ops::test_memory());
        csr.add_edge("a", "KNOWS", "b").unwrap();
        csr.add_edge("b", "KNOWS", "c").unwrap();
        csr.add_edge("a", "WORKS", "d").unwrap();
        let mut map = HashMap::new();
        map.insert("social".to_string(), Arc::new(csr));
        Arc::new(Mutex::new(map))
    }

    #[test]
    fn test_neighbors() {
        let m = make_csr_map_with_graph();
        let r = neighbors(&m, "social", "a", &["KNOWS"], Direction::Out).unwrap();
        assert_eq!(r.rows.len(), 1);
        assert_eq!(r.rows[0][1], Value::String("b".to_string()));
    }

    #[test]
    fn test_neighbors_multi() {
        let m = make_csr_map_with_graph();
        let node_ids = vec!["a".to_string(), "b".to_string()];
        let r = neighbors_multi(&m, "social", &node_ids, &[], Direction::Out, 0, false).unwrap();
        // a has 2 out edges (KNOWS->b, WORKS->d), b has 1 (KNOWS->c)
        assert_eq!(r.columns, ["src", "label", "neighbor"]);
        assert_eq!(r.rows.len(), 3);
    }

    #[test]
    fn test_neighbors_multi_with_weights_and_parallel_edges() {
        let mut csr = CsrIndex::new(crate::query::graph_ops::test_memory());
        csr.add_edge_weighted_with_id("a", "SHIP", "b", "fast", 2.5)
            .unwrap();
        csr.add_edge_weighted_with_id("a", "SHIP", "b", "slow", 9.0)
            .unwrap();
        csr.add_edge("a", "PING", "c").unwrap();
        let mut map = HashMap::new();
        map.insert("net".to_string(), Arc::new(csr));
        let csr_map: CsrMap = Arc::new(Mutex::new(map));

        let node_ids = vec!["a".to_string()];
        let r = neighbors_multi(&csr_map, "net", &node_ids, &[], Direction::Out, 0, true).unwrap();
        assert_eq!(r.columns, ["src", "label", "neighbor", "weight"]);
        assert_eq!(r.rows.len(), 3);
        let mut weights: Vec<(&str, f64)> = r
            .rows
            .iter()
            .map(|row| match (&row[2], &row[3]) {
                (Value::String(nb), Value::Float(w)) => (nb.as_str(), *w),
                other => panic!("unexpected row shape: {other:?}"),
            })
            .collect();
        weights.sort_by(|a, b| a.partial_cmp(b).unwrap());
        assert_eq!(weights, vec![("b", 2.5), ("b", 9.0), ("c", 1.0)]);
    }

    #[test]
    fn test_hop_bfs() {
        let m = make_csr_map_with_graph();
        let opts = GraphTraversalOptions::default();
        let r = hop(
            &m,
            "social",
            HopSpec {
                start_nodes: &["a".to_string()],
                edge_labels: &["KNOWS"],
                direction: Direction::Out,
                depth: 2,
                options: &opts,
                frontier_bitmap: None,
            },
        )
        .unwrap();
        let nodes: Vec<&str> = r.rows.iter().filter_map(|row| row[0].as_str()).collect();
        assert!(nodes.contains(&"a"));
        assert!(nodes.contains(&"b"));
        assert!(nodes.contains(&"c"));
    }

    #[test]
    fn test_path() {
        let m = make_csr_map_with_graph();
        let opts = GraphTraversalOptions::default();
        let r = path(
            &m,
            "social",
            PathSpec {
                src: "a",
                dst: "c",
                edge_labels: &["KNOWS"],
                max_depth: 5,
                options: &opts,
                frontier_bitmap: None,
            },
        )
        .unwrap();
        assert_eq!(r.rows.len(), 1);
        if let Value::Array(p) = &r.rows[0][0] {
            let names: Vec<&str> = p.iter().filter_map(|v| v.as_str()).collect();
            assert!(names.contains(&"a"));
            assert!(names.contains(&"c"));
        } else {
            panic!("expected list");
        }
    }

    #[test]
    fn test_subgraph() {
        let m = make_csr_map_with_graph();
        let opts = GraphTraversalOptions::default();
        let r = subgraph(&m, "social", &["a".to_string()], &[], 1, &opts).unwrap();
        assert_eq!(r.rows.len(), 2); // a->b KNOWS, a->d WORKS
    }
}
