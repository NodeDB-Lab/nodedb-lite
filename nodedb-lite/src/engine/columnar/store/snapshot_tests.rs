// SPDX-License-Identifier: Apache-2.0

//! Snapshot CoW isolation and structural-epoch invalidation tests for `ColumnarEngine`.

use std::sync::Arc;

use nodedb_columnar::VersionCut;
use nodedb_types::columnar::{ColumnDef, ColumnType, ColumnarProfile, ColumnarSchema};
use nodedb_types::value::Value;

use super::state::ColumnarEngine;
use crate::PagedbStorageMem;
use crate::engine::columnar::TruncateEnd;
use crate::engine::fts::critical::CriticalCommits;
use crate::error::LiteError;
use crate::query::engine::{test_governor, test_scoped_memory};
use crate::storage::engine::StorageEngine;
use crate::storage::pinned_read::SharedPin;
use crate::storage::snapshot_scope::with_snapshot_scope;

fn row(id: i64, v: i64) -> Vec<Value> {
    vec![Value::Integer(id), Value::Integer(v)]
}

async fn setup_engine(
    bitemporal: bool,
) -> (
    Arc<PagedbStorageMem>,
    Arc<CriticalCommits>,
    ColumnarEngine<PagedbStorageMem>,
) {
    let storage = Arc::new(PagedbStorageMem::open_in_memory().await.expect("storage"));
    let commits = Arc::new(CriticalCommits::default());
    let governor = test_governor();
    let engine = ColumnarEngine::new_with_commits(
        Arc::clone(&storage),
        test_scoped_memory(&governor, nodedb_mem::EngineId::Columnar),
        Arc::clone(&commits),
    );
    let schema = ColumnarSchema::new(vec![
        ColumnDef::required("id", ColumnType::Int64).with_primary_key(),
        ColumnDef::nullable("v", ColumnType::Int64),
    ])
    .expect("schema");
    engine
        .create_collection("c", schema, ColumnarProfile::Plain, bitemporal)
        .await
        .expect("create collection");
    (storage, commits, engine)
}

async fn sorted_rows(
    engine: &ColumnarEngine<PagedbStorageMem>,
    collection: &str,
) -> Vec<Vec<Value>> {
    let mut rows = engine.list_rows(collection).await.expect("list_rows");
    rows.sort_by_key(|r| match r.first() {
        Some(Value::Integer(id)) => *id,
        _ => i64::MIN,
    });
    rows
}

#[tokio::test]
async fn snapshot_reads_pre_commit_rows_and_pinned_segments_across_insert_update_delete_flush_truncate()
 {
    let (storage, commits, engine) = setup_engine(false).await;
    engine
        .insert("c", &row(1, 10), 100)
        .await
        .expect("insert 1");
    engine
        .insert("c", &row(2, 20), 100)
        .await
        .expect("insert 2");
    engine.flush_collection("c").await.expect("flush 1");
    engine
        .insert("c", &row(3, 30), 150)
        .await
        .expect("insert 3");
    commits.snapshots.publish_ordinal(150);

    let sid_1 = engine
        .storage_id_for_row("c", &row(1, 10))
        .expect("storage id");

    let pin = SharedPin::new(
        storage
            .begin_snapshot_read(&commits.snapshots)
            .await
            .expect("begin snapshot"),
    );
    assert!(pin.columnar_state("c").is_some());
    let ext = storage
        .as_columnar_segment_ext()
        .expect("columnar segment ext");
    let pre_seg = ext
        .open_columnar_segment_in(&pin, "c", 1)
        .await
        .expect("pinned open segment")
        .expect("segment 1 exists");

    // Mutate via insert, update, delete, flush, and truncate after capture.
    engine
        .insert("c", &row(4, 40), 200)
        .await
        .expect("insert 4");
    engine
        .update("c", &Value::Integer(1), &row(1, 11), 210)
        .await
        .expect("update 1");
    engine
        .delete("c", &Value::Integer(2), 220)
        .await
        .expect("delete 2");
    engine.flush_collection("c").await.expect("flush 2");

    // Hold the collection's preparation lease across scoped reads (including get_by_storage_id)
    // to prove scoped readers do not block on writers or locks.
    let _writer_lease = engine.preparation_lease("c").await.expect("prep lease");
    with_snapshot_scope(SharedPin::clone(&pin), async {
        assert_eq!(
            sorted_rows(&engine, "c").await,
            vec![row(1, 10), row(2, 20), row(3, 30)]
        );
        assert_eq!(engine.live_row_count("c").expect("live count"), 3);
        let segs = engine.read_segments("c").await.expect("pinned segments");
        assert_eq!(segs.len(), 1);
        assert_eq!(segs[0].0, 1);
        assert_eq!(segs[0].1.as_slice(), pre_seg.as_ref());
        assert_eq!(
            engine
                .get_by_storage_id("c", &sid_1)
                .await
                .expect("pinned hydrate"),
            Some(row(1, 10))
        );
    })
    .await;
    drop(_writer_lease);

    // Truncate retires the flushed segment in pagedb; pinned reader still observes segment 1.
    engine
        .truncate("c", TruncateEnd::CloseAt(300))
        .await
        .expect("truncate");
    with_snapshot_scope(SharedPin::clone(&pin), async {
        assert_eq!(
            sorted_rows(&engine, "c").await,
            vec![row(1, 10), row(2, 20), row(3, 30)]
        );
        let segs = engine
            .read_segments("c")
            .await
            .expect("pinned segments after truncate");
        assert_eq!(segs.len(), 1);
        assert_eq!(segs[0].1.as_slice(), pre_seg.as_ref());
        assert_eq!(
            ext.open_columnar_segment_in(&pin, "c", 1)
                .await
                .expect("open_in after truncate")
                .expect("segment still readable under pin")
                .as_ref(),
            pre_seg.as_ref()
        );
    })
    .await;

    // Outside the scope, truncate cleared all current rows and retired segment 1.
    assert!(
        engine
            .list_rows("c")
            .await
            .expect("unscoped rows")
            .is_empty()
    );
    assert!(
        ext.open_columnar_segment("c", 1)
            .await
            .expect("unscoped segment")
            .is_none()
    );
}

#[tokio::test]
async fn compact_alter_and_drop_invalidate_open_columnar_pins() {
    let (storage, commits, engine) = setup_engine(false).await;
    engine
        .insert("c", &row(1, 10), 100)
        .await
        .expect("insert 1");
    engine
        .insert("c", &row(2, 20), 100)
        .await
        .expect("insert 2");
    engine.flush_collection("c").await.expect("flush");
    engine
        .delete("c", &Value::Integer(1), 150)
        .await
        .expect("delete 1");
    commits.snapshots.publish_ordinal(200);

    // Capture above the delete ordinal so `compact` purges and compacts segment 1.
    let pin_compact = SharedPin::new(
        storage
            .begin_snapshot_read(&commits.snapshots)
            .await
            .expect("pin_compact"),
    );
    assert!(
        engine
            .try_compact_collection("c")
            .await
            .expect("try_compact")
    );
    with_snapshot_scope(SharedPin::clone(&pin_compact), async {
        let err = engine
            .scan_versions("c", VersionCut::Current)
            .await
            .expect_err("compact must invalidate pin");
        assert!(
            matches!(err, LiteError::SnapshotInvalidated { ref collection } if collection == "c")
        );
        let schema_err = engine
            .schema("c")
            .expect_err("schema must see invalidation");
        assert!(matches!(
            schema_err,
            LiteError::SnapshotInvalidated { ref collection } if collection == "c"
        ));
    })
    .await;
    drop(pin_compact);

    // `alter_add_column` invalidates open pins.
    let pin_alter = SharedPin::new(
        storage
            .begin_snapshot_read(&commits.snapshots)
            .await
            .expect("pin_alter"),
    );
    engine
        .alter_add_column("c", ColumnDef::nullable("note", ColumnType::String))
        .await
        .expect("alter_add_column");
    with_snapshot_scope(SharedPin::clone(&pin_alter), async {
        let err = engine
            .list_rows("c")
            .await
            .expect_err("alter must invalidate pin");
        assert!(
            matches!(err, LiteError::SnapshotInvalidated { ref collection } if collection == "c")
        );
    })
    .await;
    drop(pin_alter);

    // `drop_collection` invalidates open pins.
    let pin_drop = SharedPin::new(
        storage
            .begin_snapshot_read(&commits.snapshots)
            .await
            .expect("pin_drop"),
    );
    engine.drop_collection("c").await.expect("drop_collection");
    with_snapshot_scope(SharedPin::clone(&pin_drop), async {
        let err = engine
            .list_rows("c")
            .await
            .expect_err("drop must invalidate pin");
        assert!(
            matches!(err, LiteError::SnapshotInvalidated { ref collection } if collection == "c")
        );
    })
    .await;
}
