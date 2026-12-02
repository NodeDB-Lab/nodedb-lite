// SPDX-License-Identifier: Apache-2.0

//! The CSR passes of edge writes: staged with their write, checked before
//! the durable commit, and applied to the live CSR after it.
//!
//! Lite keys one `CsrIndex` per collection, so every edge sits under the
//! unscoped `""` CSR collection.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use nodedb_graph::{GraphError, MAX_EDGE_LABELS, MAX_NODES_PER_CSR};
use nodedb_mem::ScopedMemory;

use crate::engine::graph::index::CsrIndex;
use crate::engine::graph::published::cow_csr_mut_replaced;
use crate::error::LiteError;

/// What a CSR pass does to each edge.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum CsrPass {
    Add,
    Remove,
}

/// One CSR pass of an edge write, held until its commit applies it.
#[derive(Clone, Debug)]
pub(crate) struct StagedPass {
    pub(crate) collection: String,
    /// Each `(src, label, dst)` edge of the pass.
    pub(crate) edges: Vec<(String, String, String)>,
    pub(crate) pass: CsrPass,
}

impl StagedPass {
    /// The pass over borrowed `(src, label, dst)` edges.
    pub(crate) fn owned(collection: &str, edges: &[(&str, &str, &str)], pass: CsrPass) -> Self {
        Self {
            collection: collection.to_owned(),
            edges: edges
                .iter()
                .map(|&(src, label, dst)| (src.to_owned(), label.to_owned(), dst.to_owned()))
                .collect(),
            pass,
        }
    }

    /// Apply the pass to the CSR of its collection in `map`, forking via
    /// CoW when pinned and queuing any replaced shared `Arc` into `deferred`.
    /// An add pass creates that CSR when absent; a remove pass on an absent
    /// CSR changes nothing.
    pub(crate) fn apply_to(
        &self,
        map: &mut HashMap<String, Arc<CsrIndex>>,
        memory: &ScopedMemory,
        deferred: &mut Vec<Arc<CsrIndex>>,
    ) -> Result<(), LiteError> {
        let slot = match self.pass {
            CsrPass::Add => map
                .entry(self.collection.clone())
                .or_insert_with(|| Arc::new(CsrIndex::new(memory.clone()))),
            CsrPass::Remove => match map.get_mut(&self.collection) {
                Some(slot) => slot,
                None => return Ok(()),
            },
        };
        let (csr, replaced) = cow_csr_mut_replaced(slot, memory)?;
        if let Some(old) = replaced {
            deferred.push(old);
        }
        self.apply_to_csr(csr)
    }

    /// Apply the pass to `csr`, edge by edge, in order.
    ///
    /// An add the CSR refuses stops the pass and returns the refusal. The
    /// edges before it keep the pass.
    pub(crate) fn apply_to_csr(&self, csr: &mut CsrIndex) -> Result<(), LiteError> {
        for (src, label, dst) in &self.edges {
            match self.pass {
                CsrPass::Add => csr
                    .add_edge(src, label, dst)
                    .map_err(|e| LiteError::Storage {
                        detail: format!("graph CSR refused edge ({src})-[{label}]->({dst}): {e}"),
                    })?,
                CsrPass::Remove => csr.remove_edge(src, label, dst),
            }
        }
        Ok(())
    }
}

/// The nodes and edge labels a set of writes adds to one CSR.
#[derive(Default)]
struct Growth<'a> {
    nodes: HashSet<&'a str>,
    labels: HashSet<&'a str>,
}

/// Check that `passes` and the `(collection, node)` label writes of
/// `labeled` apply to `live` with no refusal.
///
/// A CSR refuses an add only when its node or edge label id space is full.
/// So the check counts the names the writes intern beyond the live ones. A
/// remove interns nothing. The caller holds the edge gates of every written
/// collection from this check to the apply, so no other edge write interns
/// a name between them.
pub(crate) fn check_csr_growth(
    live: &HashMap<String, Arc<CsrIndex>>,
    passes: &[StagedPass],
    labeled: &[(&str, &str)],
) -> Result<(), LiteError> {
    let mut grown: HashMap<&str, Growth<'_>> = HashMap::new();
    for staged in passes.iter().filter(|staged| staged.pass == CsrPass::Add) {
        let csr = live.get(&staged.collection);
        let growth = grown.entry(staged.collection.as_str()).or_default();
        for (src, label, dst) in &staged.edges {
            for node in [src.as_str(), dst.as_str()] {
                if !csr.is_some_and(|csr| csr.contains_node(node)) {
                    growth.nodes.insert(node);
                }
            }
            if csr.and_then(|csr| csr.label_id(label)).is_none() {
                growth.labels.insert(label.as_str());
            }
        }
    }
    for &(collection, node) in labeled {
        if !live
            .get(collection)
            .is_some_and(|csr| csr.contains_node(node))
        {
            grown.entry(collection).or_default().nodes.insert(node);
        }
    }
    for (collection, growth) in grown {
        let csr = live.get(collection);
        let nodes = csr.map_or(0, |c| c.node_count());
        let labels = csr.map_or(0, |c| c.id_to_label_list().len());
        let refusal = if nodes.saturating_add(growth.nodes.len()) > MAX_NODES_PER_CSR {
            Some(GraphError::NodeOverflow { used: nodes })
        } else if labels.saturating_add(growth.labels.len()) > MAX_EDGE_LABELS {
            Some(GraphError::LabelOverflow { used: labels })
        } else {
            None
        };
        if let Some(refusal) = refusal {
            return Err(LiteError::ProgramLimitExceeded {
                detail: format!("graph collection '{collection}' refuses the write: {refusal}"),
            });
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn memory() -> ScopedMemory {
        crate::query::graph_ops::test_memory()
    }

    fn has_edge(csr: &CsrIndex, src: &str, label: &str, dst: &str) -> bool {
        csr.edge_weight_in_collection(src, label, dst, "").is_some()
    }

    #[test]
    fn passes_apply_in_order() {
        let memory = memory();
        let mut map = HashMap::new();
        let mut deferred = Vec::new();
        let add = StagedPass::owned("g", &[("a", "E", "b")], CsrPass::Add);
        let remove = StagedPass::owned("g", &[("a", "E", "b")], CsrPass::Remove);
        add.apply_to(&mut map, &memory, &mut deferred).unwrap();
        remove.apply_to(&mut map, &memory, &mut deferred).unwrap();
        assert!(!has_edge(&map["g"], "a", "E", "b"));
        remove.apply_to(&mut map, &memory, &mut deferred).unwrap();
        add.apply_to(&mut map, &memory, &mut deferred).unwrap();
        assert!(has_edge(&map["g"], "a", "E", "b"));
        assert!(deferred.is_empty());
    }

    #[test]
    fn a_remove_on_an_absent_csr_creates_none() {
        let memory = memory();
        let mut map = HashMap::new();
        let mut deferred = Vec::new();
        StagedPass::owned("g", &[("a", "E", "b")], CsrPass::Remove)
            .apply_to(&mut map, &memory, &mut deferred)
            .unwrap();
        assert!(map.is_empty());
    }

    #[test]
    fn writes_within_the_id_spaces_pass_the_check() {
        let mut map = HashMap::new();
        map.insert("g".to_owned(), Arc::new(CsrIndex::new(memory())));
        let passes = [
            StagedPass::owned("g", &[("a", "E", "b")], CsrPass::Add),
            StagedPass::owned("h", &[("a", "E", "b")], CsrPass::Remove),
        ];
        check_csr_growth(&map, &passes, &[("g", "c")]).unwrap();
    }
}
