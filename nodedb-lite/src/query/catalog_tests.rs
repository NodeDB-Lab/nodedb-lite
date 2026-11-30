use nodedb_types::collection::CollectionType;
use nodedb_types::collection_config::{PartitionStrategy, PrimaryEngine};
use nodedb_types::columnar::{ColumnDef, ColumnType, StrictSchema};
use nodedb_types::error::{ErrorCode, NodeDbError};
use nodedb_types::id::DatabaseId;
use nodedb_types::sync::wire::CollectionDescriptor;

use super::*;
use crate::storage::engine::StorageEngine;
use crate::storage::pinned_read::SharedPin;
use crate::storage::snapshot::{SnapshotCore, SnapshotLimits};
use crate::storage::snapshot_scope::with_snapshot_scope;
use crate::{NodeDbLite, PagedbStorageMem};

async fn make_db() -> Arc<NodeDbLite<PagedbStorageMem>> {
    let storage = PagedbStorageMem::open_in_memory().await.unwrap();
    NodeDbLite::open(storage).await.unwrap()
}

fn descriptor(name: &str, ct: CollectionType, bitemporal: bool) -> CollectionDescriptor {
    CollectionDescriptor {
        tenant_id: 1,
        database_id: DatabaseId::new(1),
        name: name.into(),
        collection_type: ct,
        bitemporal,
        crdt: false,
        fields: vec![("v".into(), "BIGINT".into())],
        primary: PrimaryEngine::Document,
        vector_primary: None,
        partition_strategy: PartitionStrategy::default(),
        declared_primary_key: Vec::new(),
        descriptor_version: 1,
        added_columns: Vec::new(),
    }
}

async fn catalog_for(db: &NodeDbLite<PagedbStorageMem>) -> LiteCatalog<PagedbStorageMem> {
    let metas =
        crate::nodedb::collection::ddl::load_persisted_collection_metas(db.storage.as_ref())
            .await
            .unwrap();
    LiteCatalog::new(
        Arc::clone(&db.crdt),
        Arc::clone(&db.strict),
        Arc::clone(&db.columnar),
        metas,
    )
}

/// lite#3 repro: a synced strict collection must surface its REAL engine,
/// bitemporal flag, and columns from persisted metadata — not the old
/// hardcoded `bitemporal: false` / fake schema. This assertion FAILS
/// against the pre-fix catalog because that path always returned
/// `bitemporal: false`.
#[tokio::test]
async fn synced_strict_surfaces_real_engine_and_bitemporal() {
    let db = make_db().await;
    let schema = StrictSchema::new(vec![
        ColumnDef::required("id", ColumnType::Int64).with_primary_key(),
        ColumnDef::nullable("name", ColumnType::String),
    ])
    .unwrap();
    let desc = descriptor("s", CollectionType::strict(schema), true);
    db.register_collection_from_descriptor(&desc).await.unwrap();

    let catalog = catalog_for(&db).await;
    let info = catalog
        .get_collection(DatabaseId::new(1), "s")
        .unwrap()
        .expect("collection surfaced");

    assert_eq!(info.engine, EngineType::DocumentStrict);
    assert!(
        info.bitemporal,
        "lite#3: bitemporal must be REAL, not hardcoded false"
    );
    assert_eq!(info.primary_key.as_deref(), Some("id"));
    assert_eq!(info.columns.len(), 2);
    assert_eq!(info.columns[0].name, "id");
}

/// A synced timeseries collection surfaces to the SQL planner as `Columnar`
/// (Lite plans all columnar-family via the columnar path; the profile lives
/// engine-side) and correctly carries the bitemporal flag from the meta —
/// even though it is created lazily engine-side (no in-memory schema yet).
#[tokio::test]
async fn synced_timeseries_surfaces_engine_from_meta() {
    let db = make_db().await;
    let desc = descriptor("t", CollectionType::timeseries("ts", "1h"), true);
    db.register_collection_from_descriptor(&desc).await.unwrap();

    let catalog = catalog_for(&db).await;
    let info = catalog
        .get_collection(DatabaseId::new(1), "t")
        .unwrap()
        .expect("collection surfaced");

    assert_eq!(info.engine, EngineType::Columnar);
    assert!(info.bitemporal);
}

/// Regression repro: a locally-created timeseries collection (via
/// `columnar.create_collection`, the path used by `query/ddl/timeseries.rs`)
/// has NO persisted `CollectionMeta` — it hits the fallback branch. The
/// fallback must surface the `Columnar` engine (Lite plans columnar-family
/// SQL via the columnar path) WITH the engine's real columns, not empty
/// columns (empty columns broke row resolution / SELECT).
#[tokio::test]
async fn fallback_timeseries_surfaces_real_columns() {
    let db = make_db().await;
    let schema = nodedb_types::columnar::ColumnarSchema {
        columns: vec![
            ColumnDef::required("time", ColumnType::Timestamp),
            ColumnDef::nullable("value", ColumnType::Float64),
        ],
        version: 1,
    };
    db.columnar
        .create_collection(
            "metrics",
            schema,
            nodedb_types::columnar::ColumnarProfile::Timeseries {
                time_key: "time".into(),
                interval: "1h".into(),
            },
            false,
        )
        .await
        .unwrap();

    // No persisted meta for this collection — confirms the fallback path.
    let metas =
        crate::nodedb::collection::ddl::load_persisted_collection_metas(db.storage.as_ref())
            .await
            .unwrap();
    assert!(!metas.contains_key("metrics"));

    let catalog = catalog_for(&db).await;
    let info = catalog
        .get_collection(DatabaseId::new(1), "metrics")
        .unwrap()
        .expect("collection surfaced");

    assert_eq!(info.engine, EngineType::Columnar);
    assert_eq!(
        info.columns.len(),
        2,
        "timeseries fallback must surface real engine columns, not empty"
    );
    assert_eq!(info.columns[0].name, "time");
    assert_eq!(info.columns[1].name, "value");
}

/// A synced KV collection surfaces the KeyValue engine with real columns.
#[tokio::test]
async fn synced_kv_surfaces_engine_and_columns() {
    let db = make_db().await;
    let schema = StrictSchema::new(vec![
        ColumnDef::required("k", ColumnType::String).with_primary_key(),
        ColumnDef::nullable("val", ColumnType::Bytes),
    ])
    .unwrap();
    let desc = descriptor("kvc", CollectionType::kv(schema), false);
    db.register_collection_from_descriptor(&desc).await.unwrap();

    let catalog = catalog_for(&db).await;
    let info = catalog
        .get_collection(DatabaseId::new(1), "kvc")
        .unwrap()
        .expect("collection surfaced");

    assert_eq!(info.engine, EngineType::KeyValue);
    assert_eq!(info.primary_key.as_deref(), Some("k"));
    assert_eq!(info.columns.len(), 2);
}

#[tokio::test]
async fn structural_bump_invalidates_open_pin_during_plan_statement_and_catalog_checks() {
    let db = make_db().await;
    db.query_engine
        .execute_sql("CREATE TABLE orders (id BIGINT PRIMARY KEY, qty BIGINT)")
        .await
        .unwrap();
    db.query_engine
        .execute_sql("CREATE TABLE items (id BIGINT PRIMARY KEY, name TEXT)")
        .await
        .unwrap();

    let pin = SharedPin::new(
        db.storage
            .begin_snapshot_read(&db.fts_state.commits.snapshots)
            .await
            .unwrap(),
    );
    assert!(pin.check_collection("orders").is_ok());

    let planned = with_snapshot_scope(
        SharedPin::clone(&pin),
        db.query_engine
            .plan_statement("SELECT id, qty FROM orders", &[]),
    )
    .await;
    assert!(planned.is_ok());

    // Simulate a structural mutation mid-plan on a touched collection.
    let (_, catalog) = planned.unwrap();
    db.fts_state.commits.snapshots.bump_structural("orders");
    let touched = catalog.touched();
    assert!(touched.iter().any(|name| name == "orders"));
    let check_err = pin.check_collection("orders").unwrap_err();
    assert!(matches!(
        &check_err,
        LiteError::SnapshotInvalidated { collection } if collection == "orders"
    ));
    assert_eq!(
        NodeDbError::from(check_err).code(),
        ErrorCode::WRITE_CONFLICT
    );

    // Pre-plan structural bump also fails `LiteCatalog::get_collection` and `plan_statement`.
    let bumped_catalog = catalog_for(&db)
        .await
        .with_pin(Some(SharedPin::clone(&pin)));
    assert!(
        bumped_catalog
            .get_collection(DatabaseId::new(1), "orders")
            .is_err()
    );
    assert!(matches!(
        bumped_catalog.take_snapshot_error(),
        Some(LiteError::SnapshotInvalidated { ref collection }) if collection == "orders"
    ));

    let err = with_snapshot_scope(
        SharedPin::clone(&pin),
        db.query_engine
            .plan_statement("SELECT id, qty FROM orders", &[]),
    )
    .await
    .err()
    .expect("expected snapshot error");
    assert!(matches!(
        &err,
        LiteError::SnapshotInvalidated { collection } if collection == "orders"
    ));
    assert_eq!(NodeDbError::from(err).code(), ErrorCode::WRITE_CONFLICT);

    // An untouched collection continues to plan cleanly under the same pin.
    assert!(
        with_snapshot_scope(
            SharedPin::clone(&pin),
            db.query_engine
                .plan_statement("SELECT id, name FROM items", &[]),
        )
        .await
        .is_ok()
    );

    // Real DDL `ALTER TABLE` bumps `structural_seq` and invalidates pins opened beforehand.
    let pin2 = SharedPin::new(
        db.storage
            .begin_snapshot_read(&db.fts_state.commits.snapshots)
            .await
            .unwrap(),
    );
    db.query_engine
        .execute_sql("ALTER TABLE items ADD COLUMN note TEXT")
        .await
        .unwrap();
    let ddl_err = with_snapshot_scope(
        pin2,
        db.query_engine.plan_statement("SELECT id FROM items", &[]),
    )
    .await
    .err()
    .expect("expected snapshot error");
    assert!(matches!(
        &ddl_err,
        LiteError::SnapshotInvalidated { collection } if collection == "items"
    ));
}

#[tokio::test]
async fn array_drop_invalidates_open_pin_during_plan_statement() {
    let db = make_db().await;
    db.query_engine
        .execute_sql("CREATE ARRAY grid DIMS (row INT64 [0..15]) ATTRS (v INT64) TILE_EXTENTS (8)")
        .await
        .unwrap();

    let pin = SharedPin::new(
        db.storage
            .begin_snapshot_read(&db.fts_state.commits.snapshots)
            .await
            .unwrap(),
    );
    assert!(
        with_snapshot_scope(
            SharedPin::clone(&pin),
            db.query_engine
                .plan_statement("SELECT * FROM ARRAY_SLICE('grid', '{row: [0, 15]}')", &[],),
        )
        .await
        .is_ok()
    );

    db.query_engine
        .execute_sql("DROP ARRAY grid")
        .await
        .unwrap();
    let err = with_snapshot_scope(
        pin,
        db.query_engine
            .plan_statement("SELECT * FROM ARRAY_SLICE('grid', '{row: [0, 15]}')", &[]),
    )
    .await
    .err()
    .expect("expected snapshot error");
    assert!(matches!(
        &err,
        LiteError::SnapshotInvalidated { collection } if collection == "grid"
    ));
    assert_eq!(NodeDbError::from(err).code(), ErrorCode::WRITE_CONFLICT);
}

#[tokio::test]
async fn expired_pin_fails_plan_statement_with_write_conflict() {
    let db = make_db().await;
    let snapshots = Arc::new(SnapshotCore::with_limits(
        0,
        SnapshotLimits {
            max_open: 1,
            ..SnapshotLimits::default()
        },
    ));
    let first = SharedPin::new(db.storage.begin_snapshot_read(&snapshots).await.unwrap());
    let _second = SharedPin::new(db.storage.begin_snapshot_read(&snapshots).await.unwrap());

    let err = with_snapshot_scope(first, db.query_engine.plan_statement("SELECT 1", &[]))
        .await
        .err()
        .expect("expected snapshot error");
    assert!(matches!(err, LiteError::SnapshotExpired { .. }));
    assert_eq!(NodeDbError::from(err).code(), ErrorCode::WRITE_CONFLICT);
}
