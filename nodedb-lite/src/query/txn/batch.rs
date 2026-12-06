// SPDX-License-Identifier: Apache-2.0

//! `MetaOp::TransactionBatch`: physical plans that commit as one block.
//!
//! The plans run in order on one transaction block. Every write stages,
//! and the block's COMMIT persists them in one storage batch. The first
//! error drops every staged write, so the batch lands whole or not at all.
//!
//! A plan whose writes cannot stage is refused before any plan runs, with
//! SQLSTATE `25001`. A batch inside an open block stages into that block.

use std::sync::Arc;

use nodedb_physical::physical_plan::{
    ColumnarOp, CrdtOp, DocumentOp, GraphOp, MetaOp, PhysicalPlan, TextOp, TimeseriesOp, VectorOp,
};
use nodedb_types::result::QueryResult;

use crate::engine::fts::coordinator::TextMutationPermit;
use crate::error::{LiteError, TxnError};
use crate::query::engine::LiteQueryEngine;
use crate::query::kv_ops::source::WRITE_ORDER;
use crate::query::physical_visitor::LiteDataPlaneVisitor;
use crate::storage::engine::StorageEngine;

use super::block::TxnBlock;
use super::stage::TxnStage;

/// Run `plans` as one atomic block. `permit` is the admission the batch's
/// caller holds, if any.
pub(crate) async fn run<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    permit: Option<&TextMutationPermit>,
    plans: &[PhysicalPlan],
) -> Result<QueryResult, LiteError> {
    for plan in plans {
        admit(plan)?;
    }
    match permit {
        // The batch's plans join the open block of the caller's admission.
        Some(permit) => match engine.txn_blocks.block_for(permit) {
            Some(block) => run_plans(engine, permit, &block, plans).await,
            None => adopt(engine, permit, plans).await,
        },
        None => {
            if super::scope::scoped_block().is_some() {
                return Err(TxnError::WriteOutsideBlock.into());
            }
            let mut stage = TxnStage::begin(engine);
            let block = stage.block_arc();
            let ran = match stage.admit(engine).await {
                Ok(permit) => {
                    let permit = permit.clone();
                    run_plans(engine, &permit, &block, plans).await
                }
                Err(error) => Err(error),
            };
            match ran {
                Ok(result) => {
                    stage.commit(engine).await?;
                    Ok(result)
                }
                Err(error) => {
                    stage.rollback()?;
                    Err(error)
                }
            }
        }
    }
}

/// Run `plans` as a block under `permit`, which the batch's caller holds
/// and keeps. The caller's admission ends after the batch.
async fn adopt<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    permit: &TextMutationPermit,
    plans: &[PhysicalPlan],
) -> Result<QueryResult, LiteError> {
    let block = Arc::new(TxnBlock::default());
    engine.txn_blocks.open(permit, &block);
    let result = async {
        block.state()?.begin_write(engine, permit).await?;
        let result = run_plans(engine, permit, &block, plans).await?;
        let staged = std::mem::take(&mut *block.state()?);
        super::commit::publish(engine, permit, staged).await?;
        Ok(result)
    }
    .await;
    // A failed batch drops every staged write and the guards it took.
    if let Ok(mut state) = block.state() {
        drop(std::mem::take(&mut *state));
    }
    engine.txn_blocks.close(&block);
    result
}

/// Run each plan in order under `permit`, with `block` in scope.
async fn run_plans<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    permit: &TextMutationPermit,
    block: &Arc<TxnBlock>,
    plans: &[PhysicalPlan],
) -> Result<QueryResult, LiteError> {
    let mut last = QueryResult::empty();
    for plan in plans {
        let mut visitor = LiteDataPlaneVisitor {
            engine,
            permit: Some(permit),
        };
        let future = nodedb_physical::dispatch(&mut visitor, plan)?;
        last = match block.write_order()? {
            Some(order) => {
                super::scope::scope(Arc::clone(block), WRITE_ORDER.scope(order, future)).await
            }
            None => future.await,
        }?;
    }
    Ok(last)
}

/// Refuse `plan` unless every write in it stages into a block.
///
/// Reads of every engine run. Writes stage through the document unit, the
/// vector-primary statements, the edge units, the KV statements, the
/// columnar row candidate, the spatial and public sparse writes and the
/// truncate markers. A KV write that cannot stage refuses itself when it
/// runs, and the batch then drops every staged write.
fn admit(plan: &PhysicalPlan) -> Result<(), LiteError> {
    let staged = match plan {
        PhysicalPlan::Document(op) => !matches!(
            op,
            DocumentOp::Register { .. }
                | DocumentOp::DropIndex { .. }
                | DocumentOp::BackfillIndex { .. }
        ),
        PhysicalPlan::Vector(op) => matches!(
            op,
            VectorOp::Search { .. }
                | VectorOp::MultiSearch { .. }
                | VectorOp::SparseSearch { .. }
                | VectorOp::SparseInsert { .. }
                | VectorOp::SparseDelete { .. }
                | VectorOp::MultiVectorScoreSearch { .. }
                | VectorOp::QueryStats { .. }
                | VectorOp::DirectUpsert { .. }
                | VectorOp::DirectInsert { .. }
                | VectorOp::DirectInsertIfAbsent { .. }
                | VectorOp::DirectDelete { .. }
                | VectorOp::DirectUpdate { .. }
                | VectorOp::DirectTruncate { .. }
                | VectorOp::DirectBatchWrite { .. }
        ),
        PhysicalPlan::Graph(op) => !matches!(
            op,
            GraphOp::TruncateEdges { .. }
                | GraphOp::NodeEdgeGuard { .. }
                | GraphOp::NodePresenceGuard { .. }
        ),
        // A spatial write stages into the block. A spatial scan reads.
        PhysicalPlan::Kv(_) | PhysicalPlan::Query(_) | PhysicalPlan::Spatial(_) => true,
        PhysicalPlan::Columnar(op) => matches!(
            op,
            ColumnarOp::Scan { .. }
                | ColumnarOp::MaterializeScan { .. }
                | ColumnarOp::Insert { .. }
                | ColumnarOp::Update { .. }
                | ColumnarOp::Delete { .. }
                | ColumnarOp::Truncate { .. }
        ),
        PhysicalPlan::Timeseries(op) => {
            matches!(
                op,
                TimeseriesOp::Scan { .. } | TimeseriesOp::Truncate { .. }
            )
        }
        PhysicalPlan::Text(op) => matches!(
            op,
            TextOp::Search { .. }
                | TextOp::BM25ScoreScan { .. }
                | TextOp::PhraseSearch { .. }
                | TextOp::HybridSearch { .. }
                | TextOp::HybridSearchTriple { .. }
        ),
        PhysicalPlan::Crdt(op) => matches!(
            op,
            CrdtOp::Read { .. }
                | CrdtOp::GetPolicy { .. }
                | CrdtOp::ReadAtVersion { .. }
                | CrdtOp::GetVersionVector { .. }
                | CrdtOp::ExportDelta { .. }
                | CrdtOp::DocTruncate { .. }
        ),
        PhysicalPlan::Meta(MetaOp::TransactionBatch { plans, .. }) => {
            return plans.iter().try_for_each(admit);
        }
        _ => false,
    };
    if staged {
        return Ok(());
    }
    Err(TxnError::NotInTransactionBlock {
        statement: format!("the physical plan {}", plan_label(plan)),
    }
    .into())
}

/// The engine family of `plan`, for a refusal.
fn plan_label(plan: &PhysicalPlan) -> &'static str {
    match plan {
        PhysicalPlan::Vector(_) => "VectorOp",
        PhysicalPlan::Graph(_) => "GraphOp",
        PhysicalPlan::Document(_) => "DocumentOp",
        PhysicalPlan::Kv(_) => "KvOp",
        PhysicalPlan::Text(_) => "TextOp",
        PhysicalPlan::Columnar(_) => "ColumnarOp",
        PhysicalPlan::Timeseries(_) => "TimeseriesOp",
        PhysicalPlan::Crdt(_) => "CrdtOp",
        PhysicalPlan::Query(_) => "QueryOp",
        PhysicalPlan::Meta(_) => "MetaOp",
        PhysicalPlan::Spatial(_) => "SpatialOp",
        _ => "of another engine",
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use nodedb_client::{NodeDb, NodeDbGraph};
    use nodedb_types::graph::Direction;
    use nodedb_types::id::NodeId;
    use nodedb_types::{DatabaseId, QualifiedCollection, Surrogate};

    fn qualified(name: &str) -> QualifiedCollection {
        QualifiedCollection::new(DatabaseId::DEFAULT, name)
    }

    fn edge(src: &str, dst: &str) -> PhysicalPlan {
        PhysicalPlan::Graph(GraphOp::EdgePut {
            collection: qualified("g"),
            src_id: src.into(),
            label: "LINK".into(),
            dst_id: dst.into(),
            edge_id: String::new(),
            properties: Vec::new(),
            src_surrogate: Surrogate::ZERO,
            dst_surrogate: Surrogate::ZERO,
            valid_from_ms: None,
            valid_until_ms: None,
        })
    }

    fn truncate(name: &str) -> PhysicalPlan {
        PhysicalPlan::Document(DocumentOp::Truncate {
            collection: qualified(name),
            restart_identity: false,
            resolved_sum_targets: Vec::new(),
            declared_primary_key: None,
        })
    }

    async fn seeded() -> std::sync::Arc<crate::NodeDbLite<crate::PagedbStorageMem>> {
        let storage = crate::PagedbStorageMem::open_in_memory()
            .await
            .expect("storage");
        let db = crate::NodeDbLite::open(storage).await.expect("open");
        db.execute_sql("CREATE COLLECTION docs", &[])
            .await
            .expect("create");
        db.execute_sql("INSERT INTO docs (id, n) VALUES ('a', 1), ('b', 2)", &[])
            .await
            .expect("seed");
        db
    }

    async fn doc_count(db: &crate::NodeDbLite<crate::PagedbStorageMem>) -> usize {
        db.execute_sql("SELECT id FROM docs", &[])
            .await
            .expect("scan")
            .rows
            .len()
    }

    async fn edges_from(db: &crate::NodeDbLite<crate::PagedbStorageMem>, node: &str) -> usize {
        db.graph_traverse(
            "g",
            &NodeId::from_validated(node.to_owned()),
            1,
            Direction::Out,
            None,
        )
        .await
        .expect("traverse")
        .edges
        .len()
    }

    #[tokio::test]
    async fn a_batch_commits_every_plan_in_one_block() {
        let db = seeded().await;
        run(&db.query_engine, None, &[edge("a", "b"), truncate("docs")])
            .await
            .expect("batch");
        assert_eq!(doc_count(&db).await, 0);
        assert_eq!(edges_from(&db, "a").await, 1);
    }

    #[tokio::test]
    async fn a_failing_plan_drops_every_staged_write() {
        let db = seeded().await;
        // The empty source id fails after the truncate and the first edge staged.
        let failed = run(
            &db.query_engine,
            None,
            &[truncate("docs"), edge("a", "b"), edge("", "c")],
        )
        .await;
        assert!(failed.is_err(), "the bad edge fails the batch");
        assert_eq!(doc_count(&db).await, 2, "the truncate rolled back");
        assert_eq!(edges_from(&db, "a").await, 0, "the first edge rolled back");
        // The batch released its admission.
        db.execute_sql("INSERT INTO docs (id, n) VALUES ('c', 3)", &[])
            .await
            .expect("a later write");
    }

    #[tokio::test]
    async fn a_plan_that_cannot_stage_refuses_the_batch_before_any_plan_runs() {
        let db = seeded().await;
        let refused = run(
            &db.query_engine,
            None,
            &[truncate("docs"), PhysicalPlan::Meta(MetaOp::Checkpoint)],
        )
        .await
        .expect_err("refused");
        assert!(matches!(
            refused,
            LiteError::Transaction(TxnError::NotInTransactionBlock { .. })
        ));
        assert_eq!(doc_count(&db).await, 2);
    }

    #[test]
    fn a_meta_op_is_refused() {
        let checkpoint = PhysicalPlan::Meta(MetaOp::Checkpoint);
        let refused = admit(&checkpoint).expect_err("a checkpoint does not stage");
        assert!(matches!(
            refused,
            LiteError::Transaction(TxnError::NotInTransactionBlock { .. })
        ));
        let nested = PhysicalPlan::Meta(MetaOp::TransactionBatch {
            plans: vec![checkpoint],
            txn_id: None,
        });
        assert!(admit(&nested).is_err(), "a nested batch admits its plans");
        let empty = PhysicalPlan::Meta(MetaOp::TransactionBatch {
            plans: Vec::new(),
            txn_id: None,
        });
        assert!(admit(&empty).is_ok());
    }
}
