// SPDX-License-Identifier: Apache-2.0

//! SetNodeLabels and RemoveNodeLabels handlers.
//!
//! A change outside a block takes source admission and the edge gate of its
//! collection. It commits the node's label source row, then applies to the
//! live CSR through the edge unit path.

use nodedb_types::result::QueryResult;

use crate::engine::fts::coordinator::TextMutationPermit;
use crate::error::LiteError;
use crate::nodedb::graph_edges::{EdgeUnitHandles, write_node_labels};
use crate::query::engine::LiteQueryEngine;
use crate::query::txn::graph::StagedLabels;
use crate::storage::engine::StorageEngine;

/// The node `node_id` of graph collection `collection`, and the labels a change names.
pub(crate) struct NodeLabels<'a> {
    pub(crate) collection: &'a str,
    pub(crate) node_id: &'a str,
    pub(crate) labels: &'a [String],
}

/// Handle `GraphOp::SetNodeLabels`. `permit` is the caller's source
/// admission, when it holds one.
pub(crate) async fn set_node_labels<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    permit: Option<&TextMutationPermit>,
    target: NodeLabels<'_>,
) -> Result<QueryResult, LiteError> {
    write(engine, permit, target, true).await
}

/// Handle `GraphOp::RemoveNodeLabels`. `permit` is the caller's source
/// admission, when it holds one.
pub(crate) async fn remove_node_labels<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    permit: Option<&TextMutationPermit>,
    target: NodeLabels<'_>,
) -> Result<QueryResult, LiteError> {
    write(engine, permit, target, false).await
}

async fn write<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    permit: Option<&TextMutationPermit>,
    target: NodeLabels<'_>,
    set: bool,
) -> Result<QueryResult, LiteError> {
    let handles = EdgeUnitHandles {
        permit,
        ..engine.edge_unit_handles()
    };
    let change = StagedLabels {
        collection: target.collection.to_owned(),
        node: target.node_id.to_owned(),
        labels: target.labels.to_vec(),
        set,
    };
    write_node_labels(handles, change).await?;
    Ok(QueryResult {
        columns: Vec::new(),
        rows: Vec::new(),
        rows_affected: target.labels.len() as u64,
        command: Some("UPDATE".into()),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::nodedb::LockExt;

    async fn engine_with_node() -> LiteQueryEngine<crate::PagedbStorageMem> {
        let engine = crate::query::engine::test_engine().await;
        let mut csr =
            crate::engine::graph::index::CsrIndex::new(crate::query::graph_ops::test_memory());
        csr.add_edge("alice", "KNOWS", "bob").unwrap();
        let mut map = engine.csr.lock_or_recover();
        map.insert("social".to_string(), std::sync::Arc::new(csr));
        drop(crate::engine::graph::published::publish_csr_map(
            &engine.csr_published,
            &map,
        ));
        drop(map);
        engine
    }

    fn target<'a>(labels: &'a [String]) -> NodeLabels<'a> {
        NodeLabels {
            collection: "social",
            node_id: "alice",
            labels,
        }
    }

    fn alice_labels(engine: &LiteQueryEngine<crate::PagedbStorageMem>) -> Vec<String> {
        let map = engine.csr.lock_or_recover();
        let csr = map.get("social").unwrap();
        let node_raw = csr.node_id_raw("alice").unwrap();
        csr.node_labels(node_raw)
            .into_iter()
            .map(str::to_owned)
            .collect()
    }

    #[tokio::test]
    async fn test_set_node_labels() {
        let engine = engine_with_node().await;
        let labels = vec!["Person".to_string(), "Employee".to_string()];
        let r = set_node_labels(&engine, None, target(&labels))
            .await
            .unwrap();
        assert_eq!(r.rows_affected, 2);

        let node_labels = alice_labels(&engine);
        assert!(node_labels.iter().any(|label| label == "Person"));
        assert!(node_labels.iter().any(|label| label == "Employee"));
    }

    #[tokio::test]
    async fn test_remove_node_labels() {
        let engine = engine_with_node().await;
        let set = ["Person".to_string(), "Admin".to_string()];
        set_node_labels(&engine, None, target(&set)).await.unwrap();

        let removed = ["Admin".to_string()];
        let r = remove_node_labels(&engine, None, target(&removed))
            .await
            .unwrap();
        assert_eq!(r.rows_affected, 1);

        let node_labels = alice_labels(&engine);
        assert!(node_labels.iter().any(|label| label == "Person"));
        assert!(!node_labels.iter().any(|label| label == "Admin"));
    }

    #[tokio::test]
    async fn a_label_write_waits_for_the_edge_gate_of_its_collection() {
        let engine = engine_with_node().await;
        let held = engine.edge_write_gates.lock("social").await;
        let labels = ["Person".to_string()];
        let mut write = Box::pin(set_node_labels(&engine, None, target(&labels)));
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(20), &mut write)
                .await
                .is_err(),
            "the label write waits for the held gate"
        );
        assert!(
            alice_labels(&engine).is_empty(),
            "no label applies before the gate frees"
        );
        drop(held);
        write.await.unwrap();
        assert_eq!(alice_labels(&engine), vec!["Person".to_string()]);
    }

    /// A label name past the label bitset of the CSR is refused before its
    /// source row commits, so a reopen installs every stored label.
    #[tokio::test]
    async fn a_label_past_the_bitset_is_refused_before_commit() {
        let engine = engine_with_node().await;
        let held: Vec<String> = (0..crate::engine::graph::node_labels::MAX_NODE_LABEL_NAMES)
            .map(|index| format!("L{index}"))
            .collect();
        set_node_labels(&engine, None, target(&held)).await.unwrap();
        let rows_before = crate::engine::graph::node_labels::read_all(engine.storage.as_ref())
            .await
            .unwrap()
            .len();

        let extra = ["Extra".to_string()];
        let error = set_node_labels(&engine, None, target(&extra))
            .await
            .unwrap_err();
        assert!(matches!(error, LiteError::ProgramLimitExceeded { .. }));
        assert!(!alice_labels(&engine).iter().any(|label| label == "Extra"));
        assert_eq!(
            crate::engine::graph::node_labels::read_all(engine.storage.as_ref())
                .await
                .unwrap()
                .len(),
            rows_before
        );
        let stored = crate::engine::graph::node_labels::read_all(engine.storage.as_ref())
            .await
            .unwrap();
        let mut map = std::collections::HashMap::new();
        crate::engine::graph::node_labels::install(
            &mut map,
            stored,
            &crate::query::graph_ops::test_memory(),
        )
        .unwrap();
        let csr = &map["social"];
        let id = csr.node_id_raw("alice").unwrap();
        assert_eq!(csr.node_labels(id).len(), held.len());
    }
}
