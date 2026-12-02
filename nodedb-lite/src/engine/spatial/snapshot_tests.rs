// SPDX-License-Identifier: Apache-2.0

//! Snapshot cut isolation tests for spatial reads at `O_C`.

use nodedb_client::NodeDb;
use nodedb_types::BoundingBox;
use nodedb_types::Value;
use nodedb_types::document::Document;
use nodedb_types::error::ErrorCode;
use nodedb_types::geometry::{Geometry, SridGeometry};

use crate::storage::engine::StorageEngine;
use crate::storage::pinned_read::SharedPin;
use crate::storage::snapshot_scope::with_snapshot_scope;
use crate::{LiteConfig, NodeDbLite, PagedbStorageMem};

fn point(x: f64, y: f64) -> SridGeometry {
    SridGeometry::wgs84(Geometry::point(x, y))
}

fn spatial_doc(id: &str, x: f64, y: f64, tag: &str) -> Document {
    let mut doc = Document::new(id);
    doc.set(
        "loc",
        Value::String(format!("{{\"type\":\"Point\",\"coordinates\":[{x},{y}]}}")),
    );
    doc.set("tag", Value::String(tag.to_owned()));
    doc
}

#[tokio::test]
async fn nodedb_spatial_snapshot_isolates_api_and_sql_queries() {
    let storage = PagedbStorageMem::open_in_memory().await.expect("storage");
    let db = NodeDbLite::open_with_config(
        storage,
        LiteConfig {
            auto_flush_ms: 0,
            sync_enabled: false,
            ..LiteConfig::default()
        },
    )
    .await
    .expect("open");

    db.execute_sql("CREATE COLLECTION places", &[])
        .await
        .expect("create collection");
    db.document_put("places", spatial_doc("p1", 1.0, 1.0, "pre_p1"))
        .await
        .expect("put p1");
    db.spatial_insert("places", "loc", "p1", &point(1.0, 1.0))
        .await
        .expect("spatial insert p1");
    db.document_put("places", spatial_doc("p2", 1.02, 1.0, "pre_p2"))
        .await
        .expect("put p2");
    db.spatial_insert("places", "loc", "p2", &point(1.02, 1.0))
        .await
        .expect("spatial insert p2");

    let pin = SharedPin::new(
        db.storage
            .begin_snapshot_read(&db.fts_state.commits.snapshots)
            .await
            .expect("pin"),
    );

    // Post-capture: move p1 away, delete p2, and insert nearby p3.
    db.document_put("places", spatial_doc("p1", 50.0, 50.0, "post_p1"))
        .await
        .expect("move p1 doc");
    db.spatial_insert("places", "loc", "p1", &point(50.0, 50.0))
        .await
        .expect("move p1 spatial");
    db.spatial_delete("places", "loc", "p2")
        .await
        .expect("delete p2 spatial");
    db.document_delete("places", "p2")
        .await
        .expect("delete p2 doc");
    db.document_put("places", spatial_doc("p3", 1.005, 1.0, "post_p3"))
        .await
        .expect("put p3 doc");
    db.spatial_insert("places", "loc", "p3", &point(1.005, 1.0))
        .await
        .expect("insert p3 spatial");
    db.flush().await.expect("flush while pinned");

    let near_box = BoundingBox::new(0.9, 0.9, 1.1, 1.1);
    let dwithin_sql = "SELECT id, tag FROM places \
        WHERE ST_DWithin(loc, '{\"type\":\"Point\",\"coordinates\":[1.0,1.0]}', 100000) \
        ORDER BY id";

    with_snapshot_scope(SharedPin::clone(&pin), async {
        let bbox_hits = db.spatial_search_bbox("places", "loc", &near_box);
        let mut lngs: Vec<i64> = bbox_hits
            .iter()
            .map(|entry| (entry.bbox.min_lng * 1000.0).round() as i64)
            .collect();
        lngs.sort();
        assert_eq!(lngs, [1000, 1020]);

        let nn = db.spatial_nearest("places", "loc", 1.0, 1.0, 5);
        assert_eq!(nn.len(), 2);
        assert!((nn[0].bbox.min_lng - 1.0).abs() < 1e-9);
        assert!((nn[1].bbox.min_lng - 1.02).abs() < 1e-9);

        let sql_res = db.execute_sql(dwithin_sql, &[]).await.expect("sql dwithin");
        assert_eq!(
            sql_res.rows,
            vec![
                vec![Value::String("p1".into()), Value::String("pre_p1".into())],
                vec![Value::String("p2".into()), Value::String("pre_p2".into())],
            ]
        );
    })
    .await;

    let latest_sql = db
        .execute_sql(dwithin_sql, &[])
        .await
        .expect("latest dwithin");
    assert_eq!(
        latest_sql.rows,
        vec![vec![
            Value::String("p3".into()),
            Value::String("post_p3".into())
        ]]
    );

    db.fts_state.commits.snapshots.bump_structural("places");
    with_snapshot_scope(pin, async {
        assert!(
            db.spatial_search_bbox("places", "loc", &near_box)
                .is_empty()
        );
        assert!(db.spatial_nearest("places", "loc", 1.0, 1.0, 5).is_empty());
        let err = db
            .execute_sql(dwithin_sql, &[])
            .await
            .expect_err("invalidated collection");
        assert_eq!(err.code(), ErrorCode::WRITE_CONFLICT);
    })
    .await;

    db.shutdown().await;
}
