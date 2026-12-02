// SPDX-License-Identifier: Apache-2.0

//! Snapshot CoW isolation, structural-epoch invalidation, and retention horizon
//! clamping tests for the Lite array engine.

use std::sync::Arc;

use nodedb_array::query::slice::Slice;
use nodedb_array::schema::ArraySchemaBuilder;
use nodedb_array::schema::attr_spec::{AttrSpec, AttrType};
use nodedb_array::schema::dim_spec::{DimSpec, DimType};
use nodedb_array::tile::sparse_tile::{SparseRow, SparseTileBuilder};
use nodedb_array::types::TileId;
use nodedb_array::types::cell_value::value::CellValue;
use nodedb_array::types::coord::value::CoordValue;
use nodedb_array::types::domain::{Domain, DomainBound};
use nodedb_physical::physical_plan::ArrayReducer;
use nodedb_types::error::ErrorCode;
use nodedb_types::{OPEN_UPPER, Surrogate, ms_to_ordinal_upper};

use super::alter::ArrayAlter;
use super::engine::ArrayEngineState;
use super::manifest::{ArrayManifest, save_manifest};
use super::ops::aggregate::{AggregateRequest, aggregate};
use super::ops::compact::compact;
use super::ops::slice::{SliceRequest, slice};
use super::published::array_state_for_read;
use super::read::ReadAt;
use super::retention::run_retention;
use super::segments::write_segment;
use crate::error::LiteError;
use crate::query::physical_visitor::adapter::execute_surrogate_scan_at;
use crate::storage::engine::StorageEngine;
use crate::storage::pinned_read::{PinnedRead, SharedPin};
use crate::storage::publish_hook::CommitId;
use crate::storage::snapshot::SnapshotCore;
use crate::storage::snapshot_scope::with_snapshot_scope;
use crate::{LiteConfig, NodeDbLite, PagedbStorageMem};

fn schema(name: &str) -> nodedb_array::schema::ArraySchema {
    ArraySchemaBuilder::new(name)
        .dim(DimSpec::new(
            "x",
            DimType::Int64,
            Domain::new(DomainBound::Int64(0), DomainBound::Int64(63)),
        ))
        .attr(AttrSpec::new("v", AttrType::Int64, true))
        .tile_extents(vec![8])
        .build()
        .unwrap()
}

fn make_tile(s: &nodedb_array::schema::ArraySchema, x: i64, v: i64) -> nodedb_array::SparseTile {
    let mut b = SparseTileBuilder::new(s);
    b.push_row(SparseRow::live(
        &[CoordValue::Int64(x)],
        &[CellValue::Int64(v)],
        Surrogate::new(x as u32 + 1),
        0,
        OPEN_UPPER,
    ))
    .unwrap();
    b.build()
}

async fn open_db() -> Arc<NodeDbLite<PagedbStorageMem>> {
    let storage = PagedbStorageMem::open_in_memory().await.expect("storage");
    NodeDbLite::open_with_config(
        storage,
        LiteConfig {
            auto_flush_ms: 0,
            sync_enabled: false,
            ..LiteConfig::default()
        },
    )
    .await
    .expect("open db")
}

#[tokio::test]
async fn pinned_array_snapshot_isolates_memtable_and_flush_writes_lock_free() {
    let db = open_db().await;
    db.create_array("grid", schema("grid"))
        .await
        .expect("create array");

    // Pre-pin cell (1)=10 flushed to a segment, plus cell (2)=20 in memtable.
    db.array_put_cell(
        "grid",
        vec![CoordValue::Int64(1)],
        vec![CellValue::Int64(10)],
        100,
        0,
        OPEN_UPPER,
    )
    .await
    .expect("put 1");
    db.array_flush("grid").await.expect("flush 1");
    db.array_put_cell(
        "grid",
        vec![CoordValue::Int64(2)],
        vec![CellValue::Int64(20)],
        200,
        0,
        OPEN_UPPER,
    )
    .await
    .expect("put 2");

    let pin = SharedPin::new(
        db.storage
            .begin_snapshot_read(&db.fts_state.commits.snapshots)
            .await
            .expect("begin snapshot"),
    );

    // Post-pin writes: overwrite (1), add (3), delete (2), flush, then add (4) in memtable.
    db.array_put_cell(
        "grid",
        vec![CoordValue::Int64(1)],
        vec![CellValue::Int64(111)],
        300,
        0,
        OPEN_UPPER,
    )
    .await
    .expect("overwrite 1");
    db.array_put_cell(
        "grid",
        vec![CoordValue::Int64(3)],
        vec![CellValue::Int64(30)],
        300,
        0,
        OPEN_UPPER,
    )
    .await
    .expect("put 3");
    db.array_delete_cell("grid", vec![CoordValue::Int64(2)], 350)
        .await
        .expect("delete 2");
    db.array_flush("grid").await.expect("flush post-pin");
    db.array_put_cell(
        "grid",
        vec![CoordValue::Int64(4)],
        vec![CellValue::Int64(40)],
        400,
        0,
        OPEN_UPPER,
    )
    .await
    .expect("put 4");

    // Hold `db.array_state` lock across all scoped reads to prove snapshot reads
    // use `pin.array()` without locking `array_state`.
    let _writer_lock = db.array_state.lock().await;
    with_snapshot_scope(SharedPin::clone(&pin), async {
        let c1 = db
            .array_read_coord("grid", &[CoordValue::Int64(1)], None)
            .await
            .expect("read 1")
            .expect("cell 1");
        assert_eq!(c1.attrs[0], CellValue::Int64(10));

        let c2 = db
            .array_read_coord("grid", &[CoordValue::Int64(2)], None)
            .await
            .expect("read 2")
            .expect("cell 2");
        assert_eq!(c2.attrs[0], CellValue::Int64(20));

        assert!(
            db.array_read_coord("grid", &[CoordValue::Int64(3)], None)
                .await
                .expect("read 3")
                .is_none()
        );

        let sliced = db
            .array_slice("grid", vec![None], None)
            .await
            .expect("slice");
        assert_eq!(sliced.len(), 2);

        let op_slice = slice(
            &db.array_state,
            &db.storage,
            SliceRequest {
                name: "grid".into(),
                region: nodedb_array::query::region::ArrayRegion::default(),
                attr_projection: Vec::new(),
                limit: 0,
                cell_filter: None,
                at: ReadAt {
                    system_as_of: i64::MAX,
                    valid_at_ms: None,
                    temporal: false,
                },
                physical: false,
            },
        )
        .await
        .expect("ops::slice");
        assert_eq!(op_slice.rows.len(), 2);

        let op_agg = aggregate(
            &db.array_state,
            &db.storage,
            AggregateRequest {
                name: "grid".into(),
                attr_idx: 0,
                reducer: ArrayReducer::Count,
                group_by_dim: -1,
                region: None,
                cell_filter: None,
                at: ReadAt {
                    system_as_of: i64::MAX,
                    valid_at_ms: None,
                    temporal: false,
                },
                physical: false,
            },
        )
        .await
        .expect("ops::aggregate");
        assert_eq!(
            op_agg.rows,
            vec![vec![nodedb_types::value::Value::Integer(2)]]
        );

        let scan_bytes = zerompk::to_msgpack_vec(&Slice::new(vec![None])).unwrap();
        let bm =
            execute_surrogate_scan_at(&db.array_state, &db.storage, "grid", &scan_bytes, i64::MAX)
                .await
                .expect("surrogate scan");
        assert_eq!(bm.len(), 2);
    })
    .await;
    drop(_writer_lock);

    // Outside the scope, live reads observe all post-pin writes.
    assert_eq!(
        db.array_read_coord("grid", &[CoordValue::Int64(1)], None)
            .await
            .unwrap()
            .unwrap()
            .attrs[0],
        CellValue::Int64(111)
    );
    assert!(
        db.array_read_coord("grid", &[CoordValue::Int64(2)], None)
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(
        db.array_slice("grid", vec![None], None)
            .await
            .unwrap()
            .len(),
        3
    );
}

#[tokio::test]
async fn structural_array_mutations_invalidate_open_pins() {
    let db = open_db().await;
    db.create_array("arr", schema("arr"))
        .await
        .expect("create array");
    db.array_put_cell(
        "arr",
        vec![CoordValue::Int64(1)],
        vec![CellValue::Int64(10)],
        10,
        0,
        OPEN_UPPER,
    )
    .await
    .expect("put old");
    db.array_put_cell(
        "arr",
        vec![CoordValue::Int64(1)],
        vec![CellValue::Int64(20)],
        crate::runtime::now_millis_i64(),
        0,
        OPEN_UPPER,
    )
    .await
    .expect("put new");
    db.array_flush("arr").await.expect("flush");

    // alter_array bumps structural_seq.
    let pin_alter = SharedPin::new(
        db.storage
            .begin_snapshot_read(&db.fts_state.commits.snapshots)
            .await
            .expect("pin alter"),
    );
    db.array_state
        .lock()
        .await
        .alter_array(
            &db.storage,
            "arr",
            ArrayAlter {
                audit_retain_ms: Some(Some(60_000)),
                ..Default::default()
            },
        )
        .await
        .expect("alter array");
    let err = with_snapshot_scope(SharedPin::clone(&pin_alter), async {
        array_state_for_read(&db.array_state, "arr").await.err()
    })
    .await
    .expect("alter must invalidate pin");
    assert!(matches!(
        &err,
        LiteError::SnapshotInvalidated { collection } if collection == "arr"
    ));
    assert_eq!(
        nodedb_types::error::NodeDbError::from(err).code(),
        ErrorCode::WRITE_CONFLICT
    );
    drop(pin_alter);

    // compact with rewritten > 0 bumps structural_seq and republishes ArrayPublished.
    let pin_compact = SharedPin::new(
        db.storage
            .begin_snapshot_read(&db.fts_state.commits.snapshots)
            .await
            .expect("pin compact"),
    );
    let compact_res = compact(
        &db.array_state,
        &db.storage,
        "arr",
        Some(1_000),
        Some(&db.fts_state.commits.snapshots),
    )
    .await
    .expect("compact");
    assert!(compact_res.rows_affected > 0);
    let err = with_snapshot_scope(SharedPin::clone(&pin_compact), async {
        array_state_for_read(&db.array_state, "arr").await.err()
    })
    .await
    .expect("compact rewrite must invalidate pin");
    assert!(matches!(
        err,
        LiteError::SnapshotInvalidated { ref collection } if collection == "arr"
    ));
    drop(pin_compact);

    // delete_array / DROP ARRAY bumps structural_seq.
    let pin_drop = SharedPin::new(
        db.storage
            .begin_snapshot_read(&db.fts_state.commits.snapshots)
            .await
            .expect("pin drop"),
    );
    db.array_writer()
        .drop_array("arr")
        .await
        .expect("drop array");
    let err = with_snapshot_scope(SharedPin::clone(&pin_drop), async {
        array_state_for_read(&db.array_state, "arr").await.err()
    })
    .await
    .expect("drop must invalidate pin");
    assert!(matches!(
        err,
        LiteError::SnapshotInvalidated { ref collection } if collection == "arr"
    ));
}

#[tokio::test]
async fn array_retention_respects_open_snapshot_pin_horizon() {
    let storage = Arc::new(PagedbStorageMem::open_in_memory().await.unwrap());
    let s = schema("ret");
    let hash = crate::engine::array::catalog::hash_schema(&s).unwrap();
    let mut engine = ArrayEngineState::open(&storage).await.unwrap();
    let snapshots = Arc::new(SnapshotCore::starting_at(ms_to_ordinal_upper(50_000)));
    engine.set_snapshots(&snapshots);
    snapshots.set_array_published(&engine.published_handle());
    engine
        .create_array(&storage, "ret", s.clone(), Some(50_000), None)
        .await
        .unwrap();

    // Seed one segment containing versions at 95_000 ms (val=10) and 120_000 ms (val=20).
    let mut manifest = ArrayManifest::new();
    let seg_id = manifest.push_segment(0);
    let tile1 = make_tile(&s, 1, 10);
    let tile2 = make_tile(&s, 1, 20);
    write_segment(
        &storage,
        "ret",
        seg_id,
        hash,
        &[
            (TileId::new(0, 95_000), &tile1),
            (TileId::new(0, 120_000), &tile2),
        ],
    )
    .await
    .unwrap();
    save_manifest(&storage, "ret", &manifest).await.unwrap();

    // Open a pin at 50_000 ms while `now_ms - audit_retain_ms = 200_000 - 50_000 = 150_000 ms`.
    let pin = SharedPin::new(PinnedRead::unpinned(snapshots.capture(CommitId::new(1))));
    let rewritten_pinned = run_retention(
        &storage,
        "ret",
        &mut manifest,
        &s,
        hash,
        50_000,
        200_000,
        Some(&snapshots),
    )
    .await
    .unwrap();
    assert_eq!(
        rewritten_pinned, 0,
        "open snapshot pin horizon must clamp retention and prevent purge"
    );
    pin.check_collection("ret")
        .expect("clamped retention keeps pin valid");

    // Once the pin drops, retention uses full horizon 150_000 ms and rewrites the segment.
    drop(pin);
    let rewritten_after = run_retention(
        &storage,
        "ret",
        &mut manifest,
        &s,
        hash,
        50_000,
        200_000,
        Some(&snapshots),
    )
    .await
    .unwrap();
    assert_eq!(rewritten_after, 1);

    // Pre-existing pin captured at 100_000 ms when an even older version (95_000 ms) IS purged
    // gets invalidated via structural_seq BEFORE old segments are removed.
    let mut m2 = ArrayManifest::new();
    let seg2 = m2.push_segment(0);
    write_segment(
        &storage,
        "ret2",
        seg2,
        hash,
        &[
            (TileId::new(0, 20_000), &tile1),
            (TileId::new(0, 120_000), &tile2),
        ],
    )
    .await
    .unwrap();
    save_manifest(&storage, "ret2", &m2).await.unwrap();
    let snapshots2 = Arc::new(SnapshotCore::starting_at(ms_to_ordinal_upper(100_000)));
    let pin2 = PinnedRead::unpinned(snapshots2.capture(CommitId::new(2)));
    let rewritten_older = run_retention(
        &storage,
        "ret2",
        &mut m2,
        &s,
        hash,
        50_000,
        200_000,
        Some(&snapshots2),
    )
    .await
    .unwrap();
    assert_eq!(rewritten_older, 1);
    assert!(matches!(
        pin2.check_collection("ret2"),
        Err(LiteError::SnapshotInvalidated { ref collection }) if collection == "ret2"
    ));
}
