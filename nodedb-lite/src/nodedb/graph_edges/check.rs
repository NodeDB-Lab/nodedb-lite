// SPDX-License-Identifier: Apache-2.0

//! The checks every edge of a write passes before anything is written.
//!
//! They mirror the refusals Origin's `GRAPH INSERT EDGE` and `GRAPH DELETE
//! EDGE` handlers apply to each edge.

use nodedb_types::id::{EdgeId, NodeId};
use nodedb_types::protocol::edge_batch_over_cap;

use crate::error::LiteError;

/// Maximum byte length of an edge label, as on Origin.
const MAX_EDGE_LABEL_BYTES: usize = 256;

/// Refuse a call over the per-statement edge cap, before any edge is read
/// or written. The refusal is the program-limit class Origin answers with.
pub(crate) fn check_edge_count(statement: &str, count: usize) -> Result<(), LiteError> {
    match edge_batch_over_cap(statement, count) {
        Some(detail) => Err(LiteError::ProgramLimitExceeded { detail }),
        None => Ok(()),
    }
}

/// Check an edge with [`check_edge`], then return the id it is stored
/// under.
pub(super) fn checked_edge_id(
    statement: &str,
    from: &NodeId,
    to: &NodeId,
    label: &str,
    edge_id: &str,
) -> Result<EdgeId, LiteError> {
    check_edge(statement, from, to, label)?;
    EdgeId::try_with_id(from.clone(), to.clone(), label, edge_id).map_err(|e| {
        LiteError::BadRequest {
            detail: if edge_id.is_empty() {
                format!(
                    "{statement}: edge label '{}' is refused: {e}",
                    label.escape_debug()
                )
            } else {
                format!(
                    "{statement}: edge '{edge_id}' with label '{}' is refused: {e}",
                    label.escape_debug()
                )
            },
        }
    })
}

/// Refuse an edge with an empty endpoint, or a label that is empty, longer
/// than 256 bytes, or holds a control character.
fn check_edge(statement: &str, from: &NodeId, to: &NodeId, label: &str) -> Result<(), LiteError> {
    let refuse = |detail: String| Err(LiteError::BadRequest { detail });
    if from.as_str().is_empty() || to.as_str().is_empty() {
        return refuse(format!("{statement}: an edge needs a FROM and a TO node"));
    }
    if label.is_empty() {
        return refuse(format!("{statement}: an edge label must not be empty"));
    }
    if label.len() > MAX_EDGE_LABEL_BYTES {
        return refuse(format!(
            "{statement}: edge label is {} bytes; the maximum is {MAX_EDGE_LABEL_BYTES}",
            label.len()
        ));
    }
    if label.chars().any(char::is_control) {
        return refuse(format!(
            "{statement}: edge label '{}' holds a control character",
            label.escape_debug()
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn node(id: &str) -> NodeId {
        NodeId::from_validated(id.to_string())
    }

    #[test]
    fn a_plain_edge_passes() {
        assert!(check_edge("s", &node("a"), &node("b"), "KNOWS").is_ok());
    }

    #[test]
    fn bad_labels_and_endpoints_are_refused() {
        for (from, to, label) in [
            ("", "b", "E"),
            ("a", "", "E"),
            ("a", "b", ""),
            ("a", "b", "E\u{7f}"),
            ("a", "b", "E\n"),
        ] {
            assert!(
                matches!(
                    check_edge("s", &node(from), &node(to), label),
                    Err(LiteError::BadRequest { .. })
                ),
                "{from:?} {to:?} {label:?}"
            );
        }
        let long = "x".repeat(MAX_EDGE_LABEL_BYTES + 1);
        assert!(check_edge("s", &node("a"), &node("b"), &long).is_err());
    }

    #[test]
    fn the_cap_refusal_is_a_program_limit() {
        let over = nodedb_types::protocol::MAX_EDGES_PER_STATEMENT + 1;
        let err = nodedb_types::error::NodeDbError::from(check_edge_count("s", over).unwrap_err());
        assert!(matches!(
            err.details(),
            nodedb_types::error::ErrorDetails::ProgramLimitExceeded { .. }
        ));
        assert!(check_edge_count("s", over - 1).is_ok());
    }
}
