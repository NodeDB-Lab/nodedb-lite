// SPDX-License-Identifier: Apache-2.0

//! The CSR passes of edge writes: staged with their write, checked before
//! the durable commit, and applied to the live CSR after it.
//!
//! Lite keys one `CsrIndex` per collection, so every edge sits under the
//! unscoped `""` CSR collection.

use std::collections::{HashMap, HashSet};

use nodedb_graph::{GraphError, MAX_EDGE_LABELS, MAX_NODES_PER_CSR};

use crate::engine::graph::index::CsrIndex;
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

    /// Apply the pass to the CSR of its collection in `map`. An add pass
    /// creates that CSR when it is absent. A remove pass on an absent CSR
    /// changes nothing.
    pub(crate) fn apply_to(
        &self,
        map: &mut HashMap<String, CsrIndex>,
        new_csr: impl FnOnce() -> CsrIndex,
    ) -> Result<(), LiteError> {
        let csr = match self.pass {
            CsrPass::Add => map.entry(self.collection.clone()).or_insert_with(new_csr),
            CsrPass::Remove => match map.get_mut(&self.collection) {
                Some(csr) => csr,
                None => return Ok(()),
            },
        };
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
    live: &HashMap<String, CsrIndex>,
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
        let nodes = csr.map_or(0, CsrIndex::node_count);
        let labels = csr.map_or(0, |csr| csr.id_to_label_list().len());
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

    fn csr() -> CsrIndex {
        CsrIndex::new(crate::query::graph_ops::test_memory())
    }

    fn has_edge(csr: &CsrIndex, src: &str, label: &str, dst: &str) -> bool {
        csr.edge_weight_in_collection(src, label, dst, "").is_some()
    }

    #[test]
    fn passes_apply_in_order() {
        let mut map = HashMap::new();
        let add = StagedPass::owned("g", &[("a", "E", "b")], CsrPass::Add);
        let remove = StagedPass::owned("g", &[("a", "E", "b")], CsrPass::Remove);
        add.apply_to(&mut map, csr).unwrap();
        remove.apply_to(&mut map, csr).unwrap();
        assert!(!has_edge(&map["g"], "a", "E", "b"));
        remove.apply_to(&mut map, csr).unwrap();
        add.apply_to(&mut map, csr).unwrap();
        assert!(has_edge(&map["g"], "a", "E", "b"));
    }

    #[test]
    fn a_remove_on_an_absent_csr_creates_none() {
        let mut map = HashMap::new();
        StagedPass::owned("g", &[("a", "E", "b")], CsrPass::Remove)
            .apply_to(&mut map, csr)
            .unwrap();
        assert!(map.is_empty());
    }

    #[test]
    fn writes_within_the_id_spaces_pass_the_check() {
        let mut map = HashMap::new();
        map.insert("g".to_owned(), csr());
        let passes = [
            StagedPass::owned("g", &[("a", "E", "b")], CsrPass::Add),
            StagedPass::owned("h", &[("a", "E", "b")], CsrPass::Remove),
        ];
        check_csr_growth(&map, &passes, &[("g", "c")]).unwrap();
    }
}
