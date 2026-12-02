// SPDX-License-Identifier: Apache-2.0

//! The live R-trees change only after a spatial source batch commits.

use std::sync::Arc;
use std::sync::atomic::Ordering;

use nodedb_types::BoundingBox;
use nodedb_types::Namespace;
use nodedb_types::columnar::{ColumnDef, ColumnType, StrictSchema};
use nodedb_types::geometry::{Geometry, Srid, SridGeometry};
use nodedb_types::value::Value;

use super::{PreparedSpatialMutation, SpatialStep};
use crate::engine::spatial::source::{self, SOURCE_PREFIX};
use crate::engine::spatial::source_fault::SourceFaultStorage;
use crate::engine::spatial::trust;
use crate::error::LiteError;
use crate::storage::engine::StorageEngine;
use crate::{LiteConfig, NodeDbLite, PagedbStorageMem};

fn config(sync_enabled: bool) -> LiteConfig {
    LiteConfig {
        auto_flush_ms: 0,
        sync_enabled,
        ..LiteConfig::default()
    }
}

fn point(x: f64, y: f64) -> SridGeometry {
    SridGeometry::wgs84(Geometry::point(x, y))
}

fn around(x: f64, y: f64) -> BoundingBox {
    BoundingBox::new(x - 1.0, y - 1.0, x + 1.0, y + 1.0)
}

fn hits<S: StorageEngine>(db: &NodeDbLite<S>, collection: &str, x: f64, y: f64) -> usize {
    db.spatial_search_bbox(collection, "loc", &around(x, y))
        .len()
}

async fn source_rows<S: StorageEngine>(storage: &S) -> usize {
    storage
        .scan_prefix(Namespace::Spatial, SOURCE_PREFIX)
        .await
        .unwrap()
        .len()
}

async fn faulty() -> Arc<NodeDbLite<SourceFaultStorage>> {
    NodeDbLite::open_with_config(SourceFaultStorage::open().await, config(false))
        .await
        .unwrap()
}

async fn strict_places<S: StorageEngine>(db: &NodeDbLite<S>) {
    let schema = StrictSchema::new(vec![
        ColumnDef::required("id", ColumnType::Int64).with_primary_key(),
        ColumnDef::nullable("loc", ColumnType::Geometry),
    ])
    .unwrap();
    db.strict.create_collection("rows", schema).await.unwrap();
}

#[tokio::test]
async fn a_concurrent_reader_sees_no_geometry_before_the_commit() {
    let db = faulty().await;
    db.storage.pause_next_source.store(true, Ordering::SeqCst);
    let writer = {
        let db = Arc::clone(&db);
        tokio::spawn(async move { db.spatial_insert("p", "loc", "a", &point(5.0, 5.0)).await })
    };
    db.storage.source_entered.notified().await;
    assert_eq!(hits(&db, "p", 5.0, 5.0), 0, "the batch is not durable yet");
    db.storage.source_release.notify_one();
    writer.await.unwrap().unwrap();
    assert_eq!(hits(&db, "p", 5.0, 5.0), 1);
}

#[tokio::test]
async fn a_concurrent_reader_sees_no_strict_row_geometry_before_the_commit() {
    let db = faulty().await;
    strict_places(&db).await;
    db.storage.pause_next_source.store(true, Ordering::SeqCst);
    let writer = {
        let db = Arc::clone(&db);
        tokio::spawn(async move {
            db.strict_insert(
                "rows",
                &[Value::Integer(1), Value::Geometry(point(8.0, 8.0))],
            )
            .await
        })
    };
    db.storage.source_entered.notified().await;
    assert_eq!(hits(&db, "rows", 8.0, 8.0), 0);
    db.storage.source_release.notify_one();
    writer.await.unwrap().unwrap();
    assert_eq!(hits(&db, "rows", 8.0, 8.0), 1);
}

#[tokio::test]
async fn a_failed_source_batch_leaves_the_rtree_unchanged() {
    let db = faulty().await;
    db.spatial_insert("p", "loc", "a", &point(1.0, 1.0))
        .await
        .unwrap();
    db.storage.fail_next_source.store(true, Ordering::SeqCst);
    assert!(
        db.spatial_insert("p", "loc", "a", &point(30.0, 30.0))
            .await
            .is_err()
    );
    assert_eq!(hits(&db, "p", 1.0, 1.0), 1, "the old entry stays");
    assert_eq!(
        hits(&db, "p", 30.0, 30.0),
        0,
        "the refused entry never lands"
    );
    db.storage.fail_next_source.store(true, Ordering::SeqCst);
    assert!(db.spatial_delete("p", "loc", "a").await.is_err());
    assert_eq!(
        hits(&db, "p", 1.0, 1.0),
        1,
        "the refused delete keeps the entry"
    );

    strict_places(&db).await;
    db.storage.fail_next_source.store(true, Ordering::SeqCst);
    assert!(
        db.strict_insert(
            "rows",
            &[Value::Integer(1), Value::Geometry(point(9.0, 9.0))]
        )
        .await
        .is_err()
    );
    assert_eq!(hits(&db, "rows", 9.0, 9.0), 0);
    // The database still takes writes: an absent batch fences nothing.
    db.spatial_insert("p", "loc", "b", &point(2.0, 2.0))
        .await
        .unwrap();
}

#[tokio::test]
async fn a_second_srid_is_refused_before_the_batch() {
    let db = faulty().await;
    db.spatial_insert("p", "loc", "a", &point(1.0, 1.0))
        .await
        .unwrap();
    let projected = SridGeometry::new(
        Srid::new(32650).expect("valid code"),
        Geometry::point(500_000.0, 4_000_000.0),
    );
    assert!(
        db.spatial_insert("p", "loc", "b", &projected)
            .await
            .is_err()
    );
    assert_eq!(
        source_rows(db.storage.as_ref()).await,
        1,
        "the refusal wrote nothing"
    );
}

#[tokio::test]
async fn spatial_writes_after_the_last_flush_survive_a_reopen() {
    let storage = PagedbStorageMem::open_in_memory().await.unwrap();
    {
        let db = NodeDbLite::open_with_config(storage.clone(), config(false))
            .await
            .unwrap();
        strict_places(&db).await;
        db.spatial_insert("p", "loc", "a", &point(1.0, 1.0))
            .await
            .unwrap();
        db.spatial_insert("p", "loc", "gone", &point(3.0, 3.0))
            .await
            .unwrap();
        db.flush().await.unwrap();
        assert!(trust::is_complete(&storage).await.unwrap());

        db.spatial_insert("p", "loc", "a", &point(20.0, 20.0))
            .await
            .unwrap();
        // Each probe box spans 1 unit around its point and includes its
        // edges, so no two points of `p` sit within 2 units of each other.
        db.spatial_insert("p", "loc", "b", &point(10.0, 10.0))
            .await
            .unwrap();
        db.spatial_delete("p", "loc", "gone").await.unwrap();
        db.strict_insert(
            "rows",
            &[Value::Integer(1), Value::Geometry(point(7.0, 7.0))],
        )
        .await
        .unwrap();
        assert!(!trust::is_complete(&storage).await.unwrap());
    }
    let reopened = NodeDbLite::open_with_config(storage, config(false))
        .await
        .unwrap();
    assert_eq!(
        hits(&reopened, "p", 1.0, 1.0),
        0,
        "the moved entry left its old place"
    );
    assert_eq!(hits(&reopened, "p", 20.0, 20.0), 1);
    assert_eq!(hits(&reopened, "p", 10.0, 10.0), 1);
    assert_eq!(hits(&reopened, "p", 3.0, 3.0), 0, "the delete holds");
    assert_eq!(hits(&reopened, "rows", 7.0, 7.0), 1);
}

#[tokio::test]
async fn a_public_spatial_insert_is_durable_without_a_flush() {
    let storage = PagedbStorageMem::open_in_memory().await.unwrap();
    {
        let db = NodeDbLite::open_with_config(storage.clone(), config(true))
            .await
            .unwrap();
        db.spatial_insert("p", "loc", "a", &point(4.0, 4.0))
            .await
            .unwrap();
        let queue = db
            .spatial_outbound
            .as_ref()
            .expect("sync keeps a spatial queue");
        assert_eq!(
            queue.pending_insert_count().await.unwrap(),
            1,
            "the sync entry commits with the write"
        );
    }
    let reopened = NodeDbLite::open_with_config(storage, config(true))
        .await
        .unwrap();
    assert_eq!(hits(&reopened, "p", 4.0, 4.0), 1);
    let rows = source::read_all(reopened.storage.as_ref()).await.unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].geometry, point(4.0, 4.0));
}

#[tokio::test]
async fn a_strict_delete_and_a_truncate_remove_their_source_rows() {
    let storage = PagedbStorageMem::open_in_memory().await.unwrap();
    let db = NodeDbLite::open_with_config(storage.clone(), config(false))
        .await
        .unwrap();
    strict_places(&db).await;
    for id in 1..=2 {
        db.strict_insert(
            "rows",
            &[Value::Integer(id), Value::Geometry(point(id as f64, 0.0))],
        )
        .await
        .unwrap();
    }
    assert_eq!(source_rows(&storage).await, 2);
    assert!(db.strict_delete("rows", &Value::Integer(1)).await.unwrap());
    assert_eq!(source_rows(&storage).await, 1);
    db.spatial_insert("rows", "extra", "x", &point(50.0, 50.0))
        .await
        .unwrap();
    crate::query::document_ops::writes::truncate(&db.query_engine, "rows")
        .await
        .unwrap();
    assert_eq!(source_rows(&storage).await, 0);
    assert_eq!(hits(&db, "rows", 2.0, 0.0), 0);
    drop(db);
    let reopened = NodeDbLite::open_with_config(storage, config(false))
        .await
        .unwrap();
    assert_eq!(
        hits(&reopened, "rows", 2.0, 0.0),
        0,
        "the truncate holds after a reopen"
    );
}

#[tokio::test]
async fn a_metric_only_truncate_and_a_purge_clear_their_source_rows_in_their_batch() {
    let storage = PagedbStorageMem::open_in_memory().await.unwrap();
    let db = NodeDbLite::open_with_config(storage.clone(), config(false))
        .await
        .unwrap();
    db.spatial_insert("metrics", "loc", "m", &point(6.0, 6.0))
        .await
        .unwrap();
    crate::query::timeseries_ops::truncate::truncate(&db.query_engine, "metrics")
        .await
        .unwrap();
    assert_eq!(hits(&db, "metrics", 6.0, 6.0), 0);
    assert_eq!(source_rows(&storage).await, 0);

    strict_places(&db).await;
    db.strict_insert(
        "rows",
        &[Value::Integer(1), Value::Geometry(point(7.0, 7.0))],
    )
    .await
    .unwrap();
    db.query_engine
        .purge_collection_local("rows")
        .await
        .unwrap();
    assert_eq!(hits(&db, "rows", 7.0, 7.0), 0);
    assert_eq!(source_rows(&storage).await, 0);
    drop(db);
    let reopened = NodeDbLite::open_with_config(storage, config(false))
        .await
        .unwrap();
    assert_eq!(hits(&reopened, "metrics", 6.0, 6.0), 0);
    assert_eq!(hits(&reopened, "rows", 7.0, 7.0), 0);
}

fn projected(x: f64, y: f64) -> SridGeometry {
    SridGeometry::new(Srid::new(32650).expect("valid code"), Geometry::point(x, y))
}

/// A database whose `p.loc` and `q.loc` trees hold one WGS 84 entry each.
async fn two_live_trees() -> Arc<NodeDbLite<PagedbStorageMem>> {
    let storage = PagedbStorageMem::open_in_memory().await.unwrap();
    let db = NodeDbLite::open_with_config(storage, config(false))
        .await
        .unwrap();
    for collection in ["p", "q"] {
        db.spatial_insert(collection, "loc", "live", &point(1.0, 1.0))
            .await
            .unwrap();
    }
    db
}

fn unit<S: StorageEngine>(db: &NodeDbLite<S>) -> PreparedSpatialMutation {
    let mut mutation = PreparedSpatialMutation::new(db.query_engine.spatial_handles(), 7);
    mutation.cleared_before("q");
    mutation
}

fn is_mixed_srid(result: Result<(), LiteError>) -> bool {
    matches!(result, Err(LiteError::MixedSrid { .. }))
}

#[tokio::test]
async fn many_stage_calls_match_one_call_with_every_step() {
    let db = two_live_trees().await;
    let steps = vec![
        SpatialStep::put("p", "loc", "a", point(2.0, 2.0)),
        SpatialStep::put("p", "utm", "b", projected(500_000.0, 4_000_000.0)),
        SpatialStep::remove("p", "loc", "gone"),
        SpatialStep::put("q", "loc", "c", projected(500_010.0, 4_000_000.0)),
        SpatialStep::put("p", "utm", "d", projected(500_020.0, 4_000_000.0)),
    ];
    let mut each = unit(&db);
    for step in &steps {
        each.stage(vec![step.clone()]).unwrap();
    }
    let mut once = unit(&db);
    once.stage(steps).unwrap();

    assert_eq!(each.bound, once.bound);
    assert_eq!(each.entries, 4);
    assert_eq!(each.entries, once.entries);
    assert_eq!(each.steps.len(), once.steps.len());
    for mutation in [&mut each, &mut once] {
        assert!(is_mixed_srid(mutation.stage(vec![SpatialStep::put(
            "p",
            "utm",
            "e",
            point(3.0, 3.0)
        )])));
        assert!(
            is_mixed_srid(mutation.stage(vec![SpatialStep::put(
                "p",
                "loc",
                "f",
                projected(500_030.0, 4_000_000.0)
            )])),
            "the live tree binds p.loc"
        );
        mutation
            .stage(vec![SpatialStep::put(
                "q",
                "loc",
                "g",
                projected(500_040.0, 4_000_000.0),
            )])
            .unwrap();
    }
    assert_eq!(
        format!("{:?}", each.take_writes().unwrap()),
        format!("{:?}", once.take_writes().unwrap())
    );
}

#[tokio::test]
async fn a_refused_stage_call_leaves_later_stage_calls_unaffected() {
    let db = two_live_trees().await;
    let mut mutation = unit(&db);
    mutation
        .stage(vec![SpatialStep::put("p", "loc", "a", point(2.0, 2.0))])
        .unwrap();
    let refused = mutation.stage(vec![
        SpatialStep::put("p", "fresh", "x", projected(500_000.0, 4_000_000.0)),
        SpatialStep::put("p", "loc", "y", projected(500_010.0, 4_000_000.0)),
    ]);
    assert!(is_mixed_srid(refused));
    assert_eq!(mutation.steps.len(), 1, "the refusal stages no step");
    assert_eq!(mutation.writes.len(), 1, "the refusal stages no write");
    assert_eq!(mutation.entries, 1, "the refusal counts no entry");
    assert!(
        mutation
            .bound
            .get("p")
            .is_some_and(|fields| !fields.contains_key("fresh")),
        "the refusal binds no SRID"
    );
    mutation
        .stage(vec![SpatialStep::put("p", "fresh", "z", point(4.0, 4.0))])
        .unwrap();
    assert_eq!(mutation.entries, 2);
    assert_eq!(mutation.steps.len(), 2);
}
