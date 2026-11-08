// SPDX-License-Identifier: Apache-2.0

//! The CSR pass of an edge write unit: every edge in one pass under one
//! lock, with the prior state of each edge kept for a revert.
//!
//! Lite keys one `CsrIndex` per collection, so every edge sits under the
//! unscoped `""` CSR collection.

use std::borrow::Cow;

use crate::engine::graph::index::CsrIndex;
use crate::error::LiteError;

/// The CSR collection Lite's per-collection indexes hold every edge under.
const UNSCOPED: &str = "";

/// One edge a CSR pass changed, and its weight before the pass. `None`
/// means the edge was absent.
pub(crate) struct CsrChange<'a> {
    src: Cow<'a, str>,
    label: Cow<'a, str>,
    dst: Cow<'a, str>,
    prior: Option<f64>,
}

impl CsrChange<'_> {
    pub(crate) fn into_owned(self) -> CsrChange<'static> {
        CsrChange {
            src: Cow::Owned(self.src.into_owned()),
            label: Cow::Owned(self.label.into_owned()),
            dst: Cow::Owned(self.dst.into_owned()),
            prior: self.prior,
        }
    }
}

/// What a CSR pass does to each edge.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum CsrPass {
    Add,
    Remove,
}

/// A refused pass distinguishes its cause from incomplete recovery.
#[derive(Debug)]
pub(crate) struct CsrPassError {
    pub(crate) cause: Box<LiteError>,
    pub(crate) recovery_error: Option<Box<LiteError>>,
}

/// Apply `pass` to every `(src, label, dst)` edge of `edges`.
///
/// An edge the CSR refuses reverts the edges changed before it, then
/// returns the refusal.
pub(crate) fn apply_csr_pass<'a>(
    csr: &mut CsrIndex,
    edges: &[(&'a str, &'a str, &'a str)],
    pass: CsrPass,
) -> Result<Vec<CsrChange<'a>>, CsrPassError> {
    let mut changes: Vec<CsrChange<'a>> = Vec::with_capacity(edges.len());
    for &(src, label, dst) in edges {
        let prior = csr.edge_weight_in_collection(src, label, dst, UNSCOPED);
        match pass {
            CsrPass::Add => {
                if let Err(e) = csr.add_edge(src, label, dst) {
                    let refused = LiteError::Storage {
                        detail: format!("graph CSR refused edge ({src})-[{label}]->({dst}): {e}"),
                    };
                    return Err(CsrPassError {
                        cause: Box::new(refused),
                        recovery_error: revert_csr_pass(csr, changes).err().map(Box::new),
                    });
                }
            }
            CsrPass::Remove => csr.remove_edge(src, label, dst),
        }
        changes.push(CsrChange {
            src: Cow::Borrowed(src),
            label: Cow::Borrowed(label),
            dst: Cow::Borrowed(dst),
            prior,
        });
    }
    Ok(changes)
}

/// Put every edge of `changes` back to its state before the pass, last
/// edge first. Every edge is tried, and the first that cannot be put back
/// names the error.
pub(crate) fn revert_csr_pass(
    csr: &mut CsrIndex,
    changes: Vec<CsrChange<'_>>,
) -> Result<(), LiteError> {
    let mut first_error: Option<LiteError> = None;
    for change in changes.into_iter().rev() {
        let restored = csr.restore_edge_in_collection(
            &change.src,
            &change.label,
            &change.dst,
            UNSCOPED,
            change.prior,
        );
        if let Err(e) = restored
            && first_error.is_none()
        {
            first_error = Some(LiteError::Storage {
                detail: format!(
                    "reverting CSR edge ({})-[{}]->({}) failed and the edge keeps the \
                     unit's write: {e}",
                    change.src, change.label, change.dst
                ),
            });
        }
    }
    first_error.map_or(Ok(()), Err)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn csr() -> CsrIndex {
        CsrIndex::new(crate::query::graph_ops::test_memory())
    }

    #[test]
    fn a_reverted_add_removes_new_edges_and_keeps_old_ones() {
        let mut csr = csr();
        csr.add_edge("a", "E", "b").unwrap();
        let changes =
            apply_csr_pass(&mut csr, &[("a", "E", "b"), ("a", "E", "c")], CsrPass::Add).unwrap();
        revert_csr_pass(&mut csr, changes).unwrap();
        assert!(
            csr.edge_weight_in_collection("a", "E", "b", UNSCOPED)
                .is_some()
        );
        assert!(
            csr.edge_weight_in_collection("a", "E", "c", UNSCOPED)
                .is_none()
        );
    }

    #[test]
    fn a_reverted_remove_brings_the_edge_back() {
        let mut csr = csr();
        csr.add_edge("a", "E", "b").unwrap();
        let changes = apply_csr_pass(&mut csr, &[("a", "E", "b")], CsrPass::Remove).unwrap();
        assert!(
            csr.edge_weight_in_collection("a", "E", "b", UNSCOPED)
                .is_none()
        );
        revert_csr_pass(&mut csr, changes).unwrap();
        assert!(
            csr.edge_weight_in_collection("a", "E", "b", UNSCOPED)
                .is_some()
        );
    }
}
