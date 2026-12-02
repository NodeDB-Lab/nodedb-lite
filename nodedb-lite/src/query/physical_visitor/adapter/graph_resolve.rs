//! Collection resolution for graph ops that carry node IDs but no explicit
//! collection. Lite keys all edges by collection in one CSR map, so a
//! collection-less `GraphOp` (e.g. `Hop`, `Neighbors`) resolves its target by
//! scanning that map. Split out of `graph.rs` to keep the dispatcher file under
//! the size limit.

use std::collections::HashMap;
use std::sync::Arc;

use crate::engine::graph::index::CsrIndex;
use crate::engine::graph::published::CsrMap;

/// Resolve which collection a set of node IDs belongs to by scanning `map`.
///
/// Returns the first collection that contains any of the given nodes, or an
/// empty string when none is found (which produces an empty result set rather
/// than an error — matching "no such graph" semantics).
pub(super) fn resolve_collection_in_map(
    map: &HashMap<String, Arc<CsrIndex>>,
    node_ids: &[String],
) -> String {
    for (coll, csr) in map.iter() {
        for node in node_ids {
            if csr.contains_node(node) {
                return coll.clone();
            }
        }
    }
    // Fall back to the first collection in the map.
    map.keys().next().cloned().unwrap_or_default()
}

/// Resolve which collection a set of node IDs belongs to by scanning `csr_map`.
pub(super) fn resolve_collection_for_nodes(csr_map: &CsrMap, node_ids: &[String]) -> String {
    let Ok(map) = csr_map.lock() else {
        return String::new();
    };
    resolve_collection_in_map(&map, node_ids)
}
