// SPDX-License-Identifier: Apache-2.0

//! Physical spatial writes are admitted, durable, and stage inside a block.

use std::sync::Arc;
use std::sync::atomic::Ordering;

use nodedb_client::NodeDb;
use nodedb_physical::physical_plan::{DocumentOp, MetaOp, PhysicalPlan, SpatialOp};
use nodedb_types::geometry::{Geometry, Srid, SridGeometry};
use nodedb_types::result::QueryResult;
use nodedb_types::{BoundingBox, DatabaseId, Namespace, QualifiedCollection, Surrogate};

use crate::engine::spatial::source::SOURCE_PREFIX;
use crate::engine::spatial::source_fault::SourceFaultStorage;
use crate::error::LiteError;
use crate::query::physical_visitor::LiteDataPlaneVisitor;
use crate::storage::engine::StorageEngine;
use crate::{LiteConfig, NodeDbLite};

async fn database() -> Arc<NodeDbLite<SourceFaultStorage>> {
    let config = LiteConfig {
        auto_flush_ms: 0,
        sync_enabled: false,
        ..LiteConfig::default()
    };
    NodeDbLite::open_with_config(SourceFaultStorage::open().await, config)
        .await
        .unwrap()
}

fn insert(surrogate: u32, geometry: SridGeometry) -> PhysicalPlan {
    PhysicalPlan::Spatial(SpatialOp::Insert {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "p"),
        field: "loc".into(),
        surrogate: Surrogate(surrogate),
        geometry,
        provenance: None,
    })
}

fn delete(surrogate: u32) -> PhysicalPlan {
    PhysicalPlan::Spatial(SpatialOp::Delete {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "p"),
        field: "loc".into(),
        surrogate: Some(Surrogate(surrogate)),
        provenance: None,
    })
}

fn batch(plans: Vec<PhysicalPlan>) -> PhysicalPlan {
    PhysicalPlan::Meta(MetaOp::TransactionBatch {
        plans,
        txn_id: None,
    })
}

fn point(x: f64) -> SridGeometry {
    SridGeometry::wgs84(Geometry::point(x, x))
}

fn hits(db: &NodeDbLite<SourceFaultStorage>, x: f64) -> usize {
    db.spatial_search_bbox(
        "p",
        "loc",
        &BoundingBox::new(x - 1.0, x - 1.0, x + 1.0, x + 1.0),
    )
    .len()
}

async fn run(
    db: &NodeDbLite<SourceFaultStorage>,
    plan: &PhysicalPlan,
) -> Result<QueryResult, LiteError> {
    let mut visitor = LiteDataPlaneVisitor::new(&db.query_engine);
    nodedb_physical::dispatch(&mut visitor, plan)?.await
}

async fn run_ok(db: &NodeDbLite<SourceFaultStorage>, plan: &PhysicalPlan) {
    run(db, plan).await.unwrap();
}

async fn source_rows(db: &NodeDbLite<SourceFaultStorage>) -> usize {
    db.storage
        .scan_prefix(Namespace::Spatial, SOURCE_PREFIX)
        .await
        .unwrap()
        .len()
}

#[tokio::test]
async fn physical_spatial_insert_and_delete_are_admitted_and_durable() {
    let db = database().await;
    run_ok(&db, &insert(1, point(5.0))).await;
    assert_eq!(hits(&db, 5.0), 1);
    assert_eq!(source_rows(&db).await, 1);
    run_ok(&db, &delete(1)).await;
    assert_eq!(hits(&db, 5.0), 0);
    assert_eq!(source_rows(&db).await, 0);
}

#[tokio::test]
async fn a_failed_physical_insert_changes_no_index() {
    let db = database().await;
    db.storage.fail_next_source.store(true, Ordering::SeqCst);
    let error = run(&db, &insert(1, point(5.0))).await.unwrap_err();
    assert!(matches!(error, LiteError::Storage { .. }), "{error:?}");
    assert_eq!(hits(&db, 5.0), 0);
}

#[tokio::test]
async fn block_spatial_writes_appear_only_after_commit() {
    let db = database().await;
    run_ok(&db, &insert(9, point(40.0))).await;
    db.storage.pause_next_source.store(true, Ordering::SeqCst);
    let writer = {
        let db = Arc::clone(&db);
        tokio::spawn(async move {
            // Each probe box spans 1 unit around its point and includes its
            // edges, so the two inserts sit more than 2 units apart.
            let plan = batch(vec![
                insert(1, point(5.0)),
                insert(2, point(8.0)),
                delete(9),
            ]);
            run(&db, &plan).await.map(drop)
        })
    };
    db.storage.source_entered.notified().await;
    assert_eq!(hits(&db, 5.0), 0, "the block's batch is not durable yet");
    assert_eq!(
        hits(&db, 40.0),
        1,
        "the block's delete waits for its commit"
    );
    db.storage.source_release.notify_one();
    writer.await.unwrap().unwrap();
    assert_eq!(hits(&db, 5.0), 1);
    assert_eq!(hits(&db, 8.0), 1);
    assert_eq!(hits(&db, 40.0), 0);
    assert_eq!(source_rows(&db).await, 2);
}

#[tokio::test]
async fn a_block_whose_spatial_write_is_refused_commits_nothing() {
    let db = database().await;
    let projected = SridGeometry::new(
        Srid::new(32650).expect("valid code"),
        Geometry::point(500_000.0, 4_000_000.0),
    );
    let error = run(
        &db,
        &batch(vec![insert(1, point(5.0)), insert(2, projected)]),
    )
    .await
    .unwrap_err();
    assert!(matches!(error, LiteError::MixedSrid { .. }), "{error:?}");
    assert_eq!(hits(&db, 5.0), 0);
    assert_eq!(source_rows(&db).await, 0);
}

#[tokio::test]
async fn a_block_truncate_unbinds_the_srid_for_its_later_writes() {
    let db = database().await;
    db.execute_sql("CREATE COLLECTION p", &[]).await.unwrap();
    run_ok(&db, &insert(1, point(5.0))).await;
    let truncate = PhysicalPlan::Document(DocumentOp::Truncate {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "p"),
        restart_identity: false,
        resolved_sum_targets: Vec::new(),
        declared_primary_key: None,
    });
    let projected = SridGeometry::new(
        Srid::new(32650).expect("valid code"),
        Geometry::point(500_000.0, 4_000_000.0),
    );
    run(&db, &batch(vec![truncate, insert(2, projected)]))
        .await
        .unwrap();
    assert_eq!(hits(&db, 5.0), 0, "the truncate cleared the WGS 84 entry");
    let utm = BoundingBox::new(499_000.0, 3_999_000.0, 501_000.0, 4_001_000.0);
    assert_eq!(db.spatial_search_bbox("p", "loc", &utm).len(), 1);
    assert_eq!(source_rows(&db).await, 1);
}
