// SPDX-License-Identifier: Apache-2.0
//! Edge mutation `GraphOp` arms: put/delete, single and batched.
//!
//! Each arm runs the shared edge unit over the engine's edge unit handles.

use nodedb_physical::physical_plan::BatchEdge;
use nodedb_types::{QualifiedCollection, RlsWriteCheck};

use crate::error::LiteError;
use crate::query::engine::LiteQueryEngine;
use crate::query::graph_ops::edges::{self, EdgePutArgs};
use crate::storage::engine::StorageEngine;

use super::super::policy::deny_policy;
use super::dispatch::GraphFut;

/// The fields of a `GraphOp::EdgePut` past its collection.
pub(super) struct EdgePutFields<'p> {
    pub src_id: &'p str,
    pub label: &'p str,
    pub dst_id: &'p str,
    pub edge_id: &'p str,
    pub properties: &'p [u8],
    pub valid_from_ms: Option<i64>,
    pub valid_until_ms: Option<i64>,
}

pub(super) fn edge_put<'a, S: StorageEngine + 'a>(
    engine: &'a LiteQueryEngine<S>,
    permit: Option<&'a crate::engine::fts::coordinator::TextMutationPermit>,
    collection: &QualifiedCollection,
    fields: EdgePutFields<'_>,
) -> GraphFut<'a> {
    let EdgePutFields {
        src_id,
        label,
        dst_id,
        edge_id,
        properties,
        valid_from_ms,
        valid_until_ms,
    } = fields;
    let handles = crate::nodedb::graph_edges::EdgeUnitHandles {
        permit,
        ..engine.edge_unit_handles()
    };
    let collection = collection.clone();
    let src_id = src_id.to_owned();
    let label = label.to_owned();
    let dst_id = dst_id.to_owned();
    let edge_id = edge_id.to_owned();
    let properties = properties.to_vec();
    Box::pin(async move {
        edges::edge_put(
            handles,
            EdgePutArgs {
                collection: collection.as_str(),
                src_id: &src_id,
                label: &label,
                dst_id: &dst_id,
                edge_id: &edge_id,
                properties: &properties,
                valid_from_ms,
                valid_until_ms,
            },
        )
        .await
    })
}

pub(super) fn edge_put_batch<'a, S: StorageEngine + 'a>(
    engine: &'a LiteQueryEngine<S>,
    permit: Option<&'a crate::engine::fts::coordinator::TextMutationPermit>,
    batch_edges: &[BatchEdge],
) -> GraphFut<'a> {
    let handles = crate::nodedb::graph_edges::EdgeUnitHandles {
        permit,
        ..engine.edge_unit_handles()
    };
    let batch_edges = batch_edges.to_vec();
    Box::pin(async move { edges::edge_put_batch(handles, &batch_edges).await })
}

#[allow(clippy::too_many_arguments)]
pub(super) fn edge_delete<'a, S: StorageEngine + 'a>(
    engine: &'a LiteQueryEngine<S>,
    permit: Option<&'a crate::engine::fts::coordinator::TextMutationPermit>,
    collection: &QualifiedCollection,
    src_id: &str,
    label: &str,
    dst_id: &str,
    edge_id: &str,
    rls_write_check: &RlsWriteCheck,
) -> Result<GraphFut<'a>, LiteError> {
    deny_policy("GraphOp::EdgeDelete", None, &[], rls_write_check)?;
    let handles = crate::nodedb::graph_edges::EdgeUnitHandles {
        permit,
        ..engine.edge_unit_handles()
    };
    let collection = collection.clone();
    let src_id = src_id.to_owned();
    let label = label.to_owned();
    let dst_id = dst_id.to_owned();
    let edge_id = edge_id.to_owned();
    Ok(Box::pin(async move {
        edges::edge_delete(
            handles,
            (collection.as_str(), &src_id, &label, &dst_id, &edge_id),
        )
        .await
    }))
}

/// Resolve pass for a governed `EdgeDelete`: lets a follower decide the
/// write policy against the edge's live property object instead of
/// re-judging a predicate it cannot evaluate. Lite has no follower to
/// resolve for — it decides and applies `EdgeDelete` in one step.
pub(super) fn resolve_edge_delete<'a>() -> GraphFut<'a> {
    Box::pin(async move {
        Err(LiteError::Unsupported {
            detail: "GraphOp::ResolveEdgeDelete is the resolve pass of a governed \
                     edge delete Origin replays across replicas; Lite's single-node \
                     engine decides and applies EdgeDelete directly"
                .into(),
        })
    })
}

pub(super) fn edge_delete_batch<'a, S: StorageEngine + 'a>(
    engine: &'a LiteQueryEngine<S>,
    permit: Option<&'a crate::engine::fts::coordinator::TextMutationPermit>,
    batch_edges: &[BatchEdge],
) -> GraphFut<'a> {
    let handles = crate::nodedb::graph_edges::EdgeUnitHandles {
        permit,
        ..engine.edge_unit_handles()
    };
    let batch_edges = batch_edges.to_vec();
    Box::pin(async move { edges::edge_delete_batch(handles, &batch_edges).await })
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::Ordering;

    use nodedb_client::NodeDbGraph;
    use nodedb_physical::physical_plan::GraphOp;
    use nodedb_types::graph::Direction;
    use nodedb_types::id::NodeId;
    use nodedb_types::{DatabaseId, QualifiedCollection, Surrogate};

    use super::super::dispatch::dispatch;
    use crate::NodeDbLite;
    use crate::engine::graph::history;
    use crate::nodedb::graph_edges::history_fault::HistoryFaultStorage;

    fn node(id: &str) -> NodeId {
        NodeId::from_validated(id.to_string())
    }

    /// A SQL `EdgePut` of `(a)-[E]->(b)` in `h`.
    fn put_ab() -> GraphOp {
        GraphOp::EdgePut {
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, "h"),
            src_id: "a".into(),
            label: "E".into(),
            dst_id: "b".into(),
            edge_id: String::new(),
            properties: Vec::new(),
            src_surrogate: Surrogate::ZERO,
            dst_surrogate: Surrogate::ZERO,
            valid_from_ms: None,
            valid_until_ms: None,
        }
    }

    /// A database whose `h` is bitemporal. Its next history batch fails.
    async fn open_failing_once() -> Arc<NodeDbLite<HistoryFaultStorage>> {
        let storage = HistoryFaultStorage::open().await;
        history::set_bitemporal(&storage, "h", true).await.unwrap();
        let db = NodeDbLite::open(storage).await.unwrap();
        db.storage.fail_next_history.store(true, Ordering::SeqCst);
        db
    }

    /// The edge count, the out-degree of `a`, and the history row count
    /// of `h`.
    async fn edge_state(db: &NodeDbLite<HistoryFaultStorage>) -> (u64, usize, usize) {
        let edges = db
            .graph_stats(Some("h"), None)
            .await
            .unwrap()
            .first()
            .map_or(0, |s| s.edge_count);
        let out = db
            .graph_traverse("h", &node("a"), 1, Direction::Out, None)
            .await
            .unwrap()
            .edges
            .len();
        let rows = history::collection_rows(db.storage.as_ref(), "h")
            .await
            .unwrap()
            .len();
        (edges, out, rows)
    }

    /// A SQL unit and an API unit write one edge. The unit polled first
    /// fails at its history write, and the other unit runs while it waits.
    /// The failed unit must not remove the committed unit's edge.
    ///
    /// The storage yields inside each history batch, so on one
    /// current-thread runtime the second unit runs during the first's await.
    #[tokio::test(flavor = "current_thread")]
    async fn a_failed_sql_unit_does_not_revert_a_concurrent_api_write() {
        let db = open_failing_once().await;
        let op = put_ab();
        let (from, to) = (node("a"), node("b"));
        let sql = async { dispatch(&db.query_engine, &op).unwrap().await };
        let (sql, api) = tokio::join!(sql, db.graph_insert_edge("h", &from, &to, "E", None));
        assert!(
            sql.is_err(),
            "the SQL unit takes the failing batch: {sql:?}"
        );
        assert!(api.is_ok(), "the API unit commits: {api:?}");
        assert_eq!(edge_state(&db).await, (1, 1, 1), "the committed edge stays");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_failed_api_unit_does_not_revert_a_concurrent_sql_write() {
        let db = open_failing_once().await;
        let op = put_ab();
        let (from, to) = (node("a"), node("b"));
        let sql = async { dispatch(&db.query_engine, &op).unwrap().await };
        let (api, sql) = tokio::join!(db.graph_insert_edge("h", &from, &to, "E", None), sql);
        assert!(
            api.is_err(),
            "the API unit takes the failing batch: {api:?}"
        );
        assert_eq!(sql.map(|r| r.rows_affected).ok(), Some(1));
        assert_eq!(edge_state(&db).await, (1, 1, 1), "the committed edge stays");
    }

    #[tokio::test]
    async fn graph_writes_wait_for_source_admission_and_reuse_permits() {
        use super::super::dispatch::dispatch_admitted;
        use std::time::Duration;

        let db = open_failing_once().await;
        db.storage.fail_next_history.store(false, Ordering::SeqCst);
        let (from, to) = (node("a"), node("b"));
        let permit = db.fts_state.admit_exclusive().await.unwrap();
        let mut write = Box::pin(db.graph_insert_edge("h", &from, &to, "E", None));
        assert!(
            tokio::time::timeout(Duration::from_millis(10), &mut write)
                .await
                .is_err()
        );
        assert_eq!(edge_state(&db).await, (0, 0, 0));
        let collections = ["h"];
        tokio::time::timeout(
            Duration::from_secs(5),
            db.query_engine
                .edge_write_gates
                .check_available(&collections),
        )
        .await
        .unwrap();
        drop(permit);
        write.await.unwrap();
        assert_eq!(edge_state(&db).await, (1, 1, 1));

        let permit = db.fts_state.admit_exclusive().await.unwrap();
        let op = put_ab();
        let mut physical = dispatch(&db.query_engine, &op).unwrap();
        assert!(
            tokio::time::timeout(Duration::from_millis(10), &mut physical)
                .await
                .is_err()
        );
        drop(permit);
        physical.await.unwrap();

        let permit = db.fts_state.admit_exclusive().await.unwrap();
        tokio::time::timeout(
            Duration::from_secs(5),
            dispatch_admitted(&db.query_engine, Some(&permit), &op).unwrap(),
        )
        .await
        .unwrap()
        .unwrap();
    }
}
