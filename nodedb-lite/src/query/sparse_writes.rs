// SPDX-License-Identifier: Apache-2.0

//! Public sparse writes: insert and delete outside a document, and the
//! replacement of a converted collection's entries.
//!
//! A sparse write is a durable source write. Its source row and the
//! incomplete checkpoint state commit in one batch. The live index takes
//! the change only after that batch commits. No sparse write reaches
//! Origin: Lite syncs no sparse index.

use std::sync::Arc;

use nodedb_types::Value;

use crate::engine::fts::coordinator::TextMutationPermit;
use crate::engine::sparse_vector::clear::PreparedSparseReplacement;
use crate::engine::sparse_vector::mutation::{PreparedSparseMutation, SparseStep};
use crate::error::LiteError;
use crate::query::engine::LiteQueryEngine;
use crate::runtime::next_system_ordinal;
use crate::storage::engine::StorageEngine;
use crate::storage::source_commit::OwnedPreparedSource;

/// Commit `step` as one durable sparse write under `permit`. Returns
/// whether the index held the document before the write.
///
/// A delete of a document the index does not hold writes nothing. Inside a
/// transaction block the write stages into the block and commits with the
/// block's COMMIT.
pub(crate) async fn write_sparse<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    permit: &TextMutationPermit,
    step: SparseStep,
) -> Result<bool, LiteError> {
    if let Some(block) = engine.txn_blocks.block_for(permit) {
        return crate::query::txn::sparse::stage(engine, permit, &block, step).await;
    }
    engine.fts_state.commits.check_available()?;
    let ordinal = next_system_ordinal(permit.ordinal_admission());
    let mut mutation = PreparedSparseMutation::new(Arc::clone(&engine.sparse_state), ordinal);
    let held = mutation.stage(step)?;
    if mutation.is_empty() {
        return Ok(held);
    }
    let writes = mutation.take_writes()?;
    OwnedPreparedSource {
        storage: Arc::clone(&engine.storage),
        registry: Arc::clone(&engine.fts_state.commits),
        writes,
        publication: mutation,
        #[cfg(not(target_arch = "wasm32"))]
        queues: Vec::new(),
        guards: Vec::new(),
    }
    .execute_admitted(permit)
    .await?;
    Ok(held)
}

/// [`write_sparse`] under `permit`. With no permit the write waits for
/// write admission and holds it until its commit resolves.
pub(crate) async fn write_sparse_admitted<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    permit: Option<&TextMutationPermit>,
    step: SparseStep,
) -> Result<bool, LiteError> {
    match permit {
        Some(permit) => write_sparse(engine, permit, step).await,
        None => {
            let guard = engine.fts_state.admit_mutation().await?;
            let result = write_sparse(engine, guard.permit(), step).await;
            guard.finish(result)
        }
    }
}

/// Replace every sparse entry of `collection` with the entries `rows`
/// derive, in one durable batch. Each row is `(id, fields)`. A conversion
/// calls it under `permit` once its rows have their new ids.
pub(crate) async fn replace_collection_entries<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    permit: &TextMutationPermit,
    collection: &str,
    rows: &[(&str, Option<Value>)],
) -> Result<(), LiteError> {
    let mut replacement = PreparedSparseReplacement::prepare(
        &engine.sparse_state,
        engine.storage.as_ref(),
        collection,
        rows,
    )
    .await?;
    if replacement.is_empty() {
        return Ok(());
    }
    engine.fts_state.commits.check_available()?;
    let writes = replacement.take_writes();
    OwnedPreparedSource {
        storage: Arc::clone(&engine.storage),
        registry: Arc::clone(&engine.fts_state.commits),
        writes,
        publication: replacement,
        #[cfg(not(target_arch = "wasm32"))]
        queues: Vec::new(),
        guards: Vec::new(),
    }
    .execute_admitted(permit)
    .await
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::Ordering;

    use nodedb_types::Namespace;

    use nodedb_client::NodeDb;
    use nodedb_physical::physical_plan::{DocumentOp, MetaOp, PhysicalPlan, VectorOp};

    use crate::engine::sparse_vector::source::SOURCE_PREFIX;
    use crate::engine::spatial::source_fault::SourceFaultStorage;
    use crate::query::physical_visitor::LiteDataPlaneVisitor;
    use crate::storage::engine::StorageEngine;
    use crate::{LiteConfig, NodeDbLite};

    async fn database() -> Arc<NodeDbLite<SourceFaultStorage>> {
        let config = LiteConfig {
            auto_flush_ms: 0,
            sync_enabled: false,
            ..LiteConfig::default()
        };
        let storage = SourceFaultStorage::open_for(Namespace::Vector, SOURCE_PREFIX).await;
        NodeDbLite::open_with_config(storage, config).await.unwrap()
    }

    async fn hits(db: &NodeDbLite<SourceFaultStorage>) -> Vec<(String, f32)> {
        db.sparse_search("c", "terms", &[(1, 1.0)], 10)
            .await
            .unwrap()
    }

    async fn source_rows(db: &NodeDbLite<SourceFaultStorage>) -> usize {
        db.storage
            .scan_prefix(Namespace::Vector, SOURCE_PREFIX)
            .await
            .unwrap()
            .len()
    }

    #[tokio::test]
    async fn a_concurrent_reader_sees_no_entry_before_commit() {
        let db = database().await;
        db.sparse_insert("c", "terms", "kept", &[(1, 1.0)])
            .await
            .unwrap();
        for delete in [false, true] {
            db.storage.pause_next_source.store(true, Ordering::SeqCst);
            let writer = {
                let db = Arc::clone(&db);
                tokio::spawn(async move {
                    if delete {
                        db.sparse_delete("c", "terms", "kept").await
                    } else {
                        db.sparse_insert("c", "terms", "new", &[(1, 2.0)])
                            .await
                            .map(|()| true)
                    }
                })
            };
            db.storage.source_entered.notified().await;
            let before = hits(&db).await;
            db.storage.source_release.notify_one();
            let written = writer.await.unwrap().unwrap();
            if delete {
                assert!(written, "the delete reports the indexed document");
                assert_eq!(before, vec![("new".into(), 2.0), ("kept".into(), 1.0)]);
                assert_eq!(hits(&db).await, vec![("new".into(), 2.0)]);
            } else {
                assert_eq!(before, vec![("kept".into(), 1.0)]);
                assert_eq!(
                    hits(&db).await,
                    vec![("new".into(), 2.0), ("kept".into(), 1.0)]
                );
            }
        }
        assert_eq!(source_rows(&db).await, 2);
    }

    #[tokio::test]
    async fn a_failed_batch_leaves_the_index_unchanged() {
        let db = database().await;
        db.sparse_insert("c", "terms", "kept", &[(1, 1.0)])
            .await
            .unwrap();
        db.storage.fail_next_source.store(true, Ordering::SeqCst);
        db.sparse_insert("c", "terms", "refused", &[(1, 5.0)])
            .await
            .unwrap_err();
        db.storage.fail_next_source.store(true, Ordering::SeqCst);
        db.sparse_delete("c", "terms", "kept").await.unwrap_err();
        assert_eq!(hits(&db).await, vec![("kept".into(), 1.0)]);
        assert_eq!(source_rows(&db).await, 1);
        assert!(
            !db.sparse_delete("c", "terms", "absent").await.unwrap(),
            "a delete of an absent document writes nothing"
        );
        assert_eq!(source_rows(&db).await, 1);
    }

    fn qc(name: &str) -> nodedb_types::QualifiedCollection {
        nodedb_types::QualifiedCollection::new(nodedb_types::DatabaseId::DEFAULT, name)
    }

    fn plan_insert(doc_id: &str, weight: f32) -> PhysicalPlan {
        PhysicalPlan::Vector(VectorOp::SparseInsert {
            collection: qc("c"),
            field_name: "terms".into(),
            doc_id: doc_id.into(),
            entries: vec![(1, weight)],
        })
    }

    fn plan_delete(doc_id: &str) -> PhysicalPlan {
        PhysicalPlan::Vector(VectorOp::SparseDelete {
            collection: qc("c"),
            field_name: "terms".into(),
            doc_id: doc_id.into(),
        })
    }

    fn block(plans: Vec<PhysicalPlan>) -> PhysicalPlan {
        PhysicalPlan::Meta(MetaOp::TransactionBatch {
            plans,
            txn_id: None,
        })
    }

    async fn run(
        db: &NodeDbLite<SourceFaultStorage>,
        plan: &PhysicalPlan,
    ) -> Result<nodedb_types::result::QueryResult, crate::error::LiteError> {
        let mut visitor = LiteDataPlaneVisitor::new(&db.query_engine);
        nodedb_physical::dispatch(&mut visitor, plan)?.await
    }

    #[tokio::test]
    async fn block_sparse_writes_apply_only_at_commit() {
        let db = database().await;
        db.sparse_insert("c", "terms", "kept", &[(1, 1.0)])
            .await
            .unwrap();
        db.storage.pause_next_source.store(true, Ordering::SeqCst);
        let writer = {
            let db = Arc::clone(&db);
            tokio::spawn(async move {
                let plan = block(vec![
                    plan_insert("new", 2.0),
                    plan_delete("kept"),
                    plan_insert("gone", 3.0),
                    plan_delete("gone"),
                ]);
                run(&db, &plan).await.map(drop)
            })
        };
        db.storage.source_entered.notified().await;
        assert_eq!(
            hits(&db).await,
            vec![("kept".into(), 1.0)],
            "the block is not durable yet"
        );
        db.storage.source_release.notify_one();
        writer.await.unwrap().unwrap();
        assert_eq!(hits(&db).await, vec![("new".into(), 2.0)]);
        // `kept` and `gone` leave a delete row each, `new` an insert row.
        assert_eq!(source_rows(&db).await, 3);
    }

    fn plan_put(doc_id: &str, literal: &str) -> PhysicalPlan {
        let body = nodedb_types::Value::Object(std::collections::HashMap::from([(
            "terms".to_owned(),
            nodedb_types::Value::String(literal.into()),
        )]));
        PhysicalPlan::Document(DocumentOp::PointPut {
            collection: qc("c"),
            document_id: doc_id.into(),
            value: zerompk::to_msgpack_vec(&body).unwrap(),
            surrogate: nodedb_types::Surrogate::ZERO,
            pk_bytes: Vec::new(),
            returning: None,
            rls_filters: Vec::new(),
            rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
            resolved_sum_targets: Vec::new(),
            valid_time: nodedb_physical::physical_plan::ValidTimeChange::default(),
        })
    }

    #[tokio::test]
    async fn in_a_block_a_later_document_write_replaces_an_earlier_sparse_write() {
        let db = database().await;
        db.execute_sql("CREATE COLLECTION c", &[]).await.unwrap();
        run(
            &db,
            &block(vec![plan_insert("d", 9.0), plan_put("d", "{1: 3.0}")]),
        )
        .await
        .unwrap();
        assert_eq!(hits(&db).await, vec![("d".into(), 3.0)]);
        assert_eq!(source_rows(&db).await, 0, "the dropped write stores no row");
    }

    #[tokio::test]
    async fn in_a_block_a_later_sparse_write_replaces_the_derived_entry() {
        let db = database().await;
        db.execute_sql("CREATE COLLECTION c", &[]).await.unwrap();
        run(
            &db,
            &block(vec![plan_put("d", "{1: 3.0}"), plan_insert("d", 9.0)]),
        )
        .await
        .unwrap();
        assert_eq!(hits(&db).await, vec![("d".into(), 9.0)]);
        assert_eq!(source_rows(&db).await, 1);
        run(
            &db,
            &block(vec![plan_put("e", "{1: 4.0}"), plan_delete("e")]),
        )
        .await
        .unwrap();
        assert_eq!(
            hits(&db).await,
            vec![("d".into(), 9.0)],
            "the later delete wins"
        );
        assert_eq!(source_rows(&db).await, 2);
    }

    #[tokio::test]
    async fn a_refused_block_stages_no_sparse_write() {
        let db = database().await;
        let refused = PhysicalPlan::Vector(VectorOp::SparseInsert {
            collection: qc("c"),
            field_name: "terms".into(),
            doc_id: "bad".into(),
            entries: vec![(1, f32::NAN)],
        });
        run(&db, &block(vec![plan_insert("a", 1.0), refused]))
            .await
            .unwrap_err();
        assert!(hits(&db).await.is_empty());
        assert_eq!(source_rows(&db).await, 0);
    }

    #[tokio::test]
    async fn a_block_truncate_clears_earlier_sparse_entries_only() {
        let db = database().await;
        db.execute_sql("CREATE COLLECTION c", &[]).await.unwrap();
        db.sparse_insert("c", "terms", "old", &[(1, 1.0)])
            .await
            .unwrap();
        let truncate = PhysicalPlan::Document(DocumentOp::Truncate {
            collection: qc("c"),
            restart_identity: false,
            resolved_sum_targets: Vec::new(),
            declared_primary_key: None,
        });
        run(
            &db,
            &block(vec![
                plan_insert("staged", 5.0),
                truncate,
                plan_insert("new", 2.0),
            ]),
        )
        .await
        .unwrap();
        assert_eq!(hits(&db).await, vec![("new".into(), 2.0)]);
        assert_eq!(source_rows(&db).await, 1);
    }

    #[tokio::test]
    async fn a_document_write_replaces_the_public_entry_and_its_row() {
        let db = database().await;
        db.sparse_insert("c", "terms", "d", &[(1, 4.0)])
            .await
            .unwrap();
        db.sparse_insert("c", "other", "d", &[(1, 4.0)])
            .await
            .unwrap();
        assert_eq!(source_rows(&db).await, 2);
        let mut document = nodedb_types::document::Document::new("d");
        document.set("terms", nodedb_types::Value::String("{1: 3.0}".into()));
        db.document_put("c", document).await.unwrap();
        assert_eq!(hits(&db).await, vec![("d".into(), 3.0)]);
        assert!(
            db.sparse_search("c", "other", &[(1, 1.0)], 10)
                .await
                .unwrap()
                .is_empty()
        );
        assert_eq!(source_rows(&db).await, 0);
    }
}
