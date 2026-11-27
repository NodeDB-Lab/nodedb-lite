// SPDX-License-Identifier: Apache-2.0

//! `CREATE SPATIAL_REF_SYS` and `DROP SPATIAL_REF_SYS`: a custom SRID in a
//! spatial index and a query, the set across a restart with an index
//! rebuild, a drop while a definition names the code, and the error code
//! Origin gives each refusal.

use nodedb_client::NodeDb;
use nodedb_lite::storage::engine::{StorageEngine, WriteOp};
use nodedb_lite::{Encryption, NodeDbLite, PagedbStorageDefault, PagedbStorageMem};
use nodedb_types::Namespace;
use nodedb_types::document::Document;
use nodedb_types::error::ErrorCode;
use nodedb_types::geometry::{Geometry, Srid, SridGeometry};
use nodedb_types::value::Value;

const SITES: &str = "sites";
const FIELD: &str = "location";

/// A transverse Mercator CRS whose origin `(101.25, 0)` maps to
/// `(123456, 0)`.
const TEST_TM: &str =
    "+proj=tmerc +lat_0=0 +lon_0=101.25 +k=0.99991 +x_0=123456 +y_0=0 +ellps=GRS80 +units=m";

fn define_sql(code: u32) -> String {
    format!("CREATE SPATIAL_REF_SYS {code} (NAME 'Test TM', PROJ '{TEST_TM}')")
}

fn at(code: u32, x: f64, y: f64) -> SridGeometry {
    SridGeometry::new(Srid::new(code).expect("valid code"), Geometry::point(x, y))
}

async fn open_in_memory() -> std::sync::Arc<NodeDbLite<PagedbStorageMem>> {
    let storage = PagedbStorageMem::open_in_memory()
        .await
        .expect("open in-memory storage");
    NodeDbLite::open(storage).await.expect("open NodeDbLite")
}

async fn exec<S: StorageEngine>(db: &NodeDbLite<S>, sql: &str) {
    db.execute_sql(sql, &[])
        .await
        .unwrap_or_else(|e| panic!("`{sql}` failed: {e}"));
}

async fn exec_code<S: StorageEngine>(db: &NodeDbLite<S>, sql: &str) -> ErrorCode {
    db.execute_sql(sql, &[])
        .await
        .map(|_| ())
        .expect_err(sql)
        .code()
}

/// Store `geom` in a document and index it, the way an app writes a site.
async fn put_site<S: StorageEngine>(db: &NodeDbLite<S>, id: &str, geom: SridGeometry) {
    let mut doc = Document::new(id);
    doc.set(FIELD, Value::Geometry(geom.clone()));
    db.document_put(SITES, doc).await.expect("document_put");
    db.spatial_insert(SITES, FIELD, id, &geom)
        .await
        .expect("spatial_insert");
}

async fn ids<S: StorageEngine>(db: &NodeDbLite<S>, sql: &str) -> Vec<String> {
    let result = db
        .execute_sql(sql, &[])
        .await
        .unwrap_or_else(|e| panic!("`{sql}` failed: {e}"));
    let mut ids: Vec<String> = result
        .rows
        .into_iter()
        .map(|row| match &row[0] {
            Value::String(s) => s.clone(),
            other => panic!("id column holds {other:?}"),
        })
        .collect();
    ids.sort();
    ids
}

fn near_query(code: u32) -> String {
    format!(
        "SELECT id FROM {SITES} WHERE \
         ST_DWithin({FIELD}, ST_GeomFromText('POINT (123456 0)', {code}), 50)"
    )
}

#[tokio::test]
async fn core_epsg_codes_remain_available() {
    let db = open_in_memory().await;
    for code in [3857, 4326]
        .into_iter()
        .chain(32601..=32661)
        .chain(32701..=32761)
    {
        db.spatial_insert(
            SITES,
            &format!("location_{code}"),
            "site",
            &at(code, 0.0, 0.0),
        )
        .await
        .unwrap_or_else(|error| panic!("core SRID {code}: {error}"));
    }
}

#[tokio::test]
async fn non_core_epsg_code_requires_the_epsg_feature() {
    let db = open_in_memory().await;
    let result = db
        .spatial_insert(SITES, FIELD, "site", &at(3375, 804_671.0, 0.0))
        .await;

    #[cfg(feature = "epsg")]
    result.expect("EPSG 3375 resolves from the full table");

    #[cfg(not(feature = "epsg"))]
    {
        let error = result.expect_err("EPSG 3375 is absent from the core table");
        assert_eq!(error.code(), ErrorCode::DATA_EXCEPTION, "{error}");
    }
}

/// A geometry in an undefined SRID is refused. Once the statement defines
/// the code, the index takes it and a query in it finds the near site.
#[tokio::test]
async fn a_defined_srid_indexes_and_queries() {
    let db = open_in_memory().await;
    let err = db
        .spatial_insert(SITES, FIELD, "early", &at(910_101, 123_456.0, 0.0))
        .await
        .expect_err("an undefined SRID is refused");
    assert_eq!(err.code(), ErrorCode::DATA_EXCEPTION, "{err}");

    exec(&db, &define_sql(910_101)).await;
    put_site(&db, "near", at(910_101, 123_486.0, 0.0)).await;
    put_site(&db, "far", at(910_101, 133_456.0, 0.0)).await;

    assert_eq!(ids(&db, &near_query(910_101)).await, ["near"]);
}

/// The set and its tombstones survive a restart. With the spatial
/// checkpoint gone, the index rebuilds from the stored rows against the
/// loaded set.
#[tokio::test]
async fn a_restart_keeps_the_set_and_the_index_rebuilds() {
    let dir = tempfile::tempdir().expect("create tempdir");
    let path = dir.path().join("spatial_ref_sys.db");

    {
        let storage = PagedbStorageDefault::open(&path, Encryption::Plaintext)
            .await
            .expect("open storage");
        let db = NodeDbLite::open(storage).await.expect("open NodeDbLite");
        exec(&db, &define_sql(910_101)).await;
        exec(&db, &define_sql(910_102)).await;
        exec(&db, "DROP SPATIAL_REF_SYS 910102").await;
        put_site(&db, "near", at(910_101, 123_486.0, 0.0)).await;
        put_site(&db, "far", at(910_101, 133_456.0, 0.0)).await;
        db.flush().await.expect("flush");
        db.shutdown().await;
    }

    {
        let storage = PagedbStorageDefault::open(&path, Encryption::Plaintext)
            .await
            .expect("open storage to drop the spatial checkpoint");
        // Removing only the catalog corrupts the atomic checkpoint. Remove all KV
        // records to model absence; unreferenced native objects remain inactive.
        let mut cursor = None;
        let mut removed = 0;
        loop {
            let keys = storage
                .scan_keys_range(Namespace::Spatial, cursor.as_deref(), None, 128)
                .await
                .expect("read spatial checkpoint keys");
            let Some(mut last) = keys.last().cloned() else {
                break;
            };
            last.push(0);
            cursor = Some(last);
            let ops: Vec<_> = keys
                .into_iter()
                .map(|key| WriteOp::Delete {
                    ns: Namespace::Spatial,
                    key,
                })
                .collect();
            removed += ops.len();
            storage
                .batch_write(&ops)
                .await
                .expect("remove complete spatial checkpoint");
        }
        assert!(removed > 0, "the flushed spatial checkpoint existed");
        assert_eq!(storage.count(Namespace::Spatial).await.unwrap(), 0);
    }

    let storage = PagedbStorageDefault::open(&path, Encryption::Plaintext)
        .await
        .expect("reopen storage");
    let db = NodeDbLite::open(storage).await.expect("reopen NodeDbLite");
    assert_eq!(ids(&db, &near_query(910_101)).await, ["near"]);
    assert_eq!(
        exec_code(&db, &define_sql(910_102)).await,
        ErrorCode::ALREADY_EXISTS,
        "a dropped code stays retired after a restart"
    );
    assert_eq!(
        exec_code(&db, &define_sql(910_101)).await,
        ErrorCode::ALREADY_EXISTS
    );
}

/// A drop refuses while a partial-index predicate names the code in an
/// SRID role, as Origin refuses it. The same number in another role names
/// nothing. Stored rows and their index entries are data: once the
/// predicate is gone the drop applies, and the code no longer resolves.
#[tokio::test]
async fn a_drop_refuses_while_a_definition_names_the_code() {
    let db = open_in_memory().await;
    exec(&db, &define_sql(910_105)).await;
    put_site(&db, "near", at(910_105, 123_486.0, 0.0)).await;
    exec(&db, "CREATE COLLECTION parcels").await;
    exec(
        &db,
        "CREATE INDEX by_amount ON parcels (label) WHERE amount < 910105",
    )
    .await;
    exec(
        &db,
        "CREATE INDEX by_x ON parcels (code) WHERE ST_X(ST_Transform(loc, 910105)) > 0",
    )
    .await;

    let err = db
        .execute_sql("DROP SPATIAL_REF_SYS 910105", &[])
        .await
        .expect_err("a named code is refused");
    assert_eq!(err.code(), ErrorCode::DEPENDENT_OBJECTS_EXIST, "{err}");
    let message = err.to_string();
    assert!(
        message.contains("collection 'parcels': index 'by_x' predicate"),
        "{message}"
    );
    assert!(!message.contains("by_amount"), "{message}");
    db.spatial_insert(SITES, FIELD, "still", &at(910_105, 123_500.0, 0.0))
        .await
        .expect("the refused drop leaves the code live");

    exec(&db, "DROP INDEX by_x").await;
    exec(&db, "DROP SPATIAL_REF_SYS 910105").await;
    let err = db
        .spatial_insert(SITES, FIELD, "late", &at(910_105, 123_456.0, 0.0))
        .await
        .expect_err("a dropped code no longer resolves");
    assert_eq!(err.code(), ErrorCode::DATA_EXCEPTION, "{err}");
    let err = db
        .execute_sql(&near_query(910_105), &[])
        .await
        .expect_err("a query geometry in a dropped code is refused");
    assert_eq!(err.code(), ErrorCode::PLAN_ERROR, "{err}");
    assert!(err.to_string().contains("SRID 910105 was dropped"), "{err}");
}

#[tokio::test]
async fn index_predicates_allow_undefined_codes_and_refuse_retired_codes() {
    let db = open_in_memory().await;
    exec(&db, "CREATE COLLECTION parcels").await;
    exec(
        &db,
        "CREATE INDEX by_x ON parcels (code) WHERE ST_X(ST_Transform(loc, 910115)) > 0",
    )
    .await;
    exec(&db, &define_sql(910_115)).await;
    assert_eq!(
        exec_code(&db, "DROP SPATIAL_REF_SYS 910115").await,
        ErrorCode::DEPENDENT_OBJECTS_EXIST
    );
    exec(&db, "DROP INDEX by_x").await;
    exec(&db, "DROP SPATIAL_REF_SYS 910115").await;

    let error = db
        .execute_sql(
            "CREATE INDEX by_x ON parcels (code) WHERE ST_X(ST_Transform(loc, 910115)) > 0",
            &[],
        )
        .await
        .expect_err("a retired predicate code is refused");
    assert_eq!(error.code(), ErrorCode::DATA_EXCEPTION, "{error}");
    assert!(
        error.to_string().contains("SRID 910115 was dropped"),
        "{error}"
    );
    exec(
        &db,
        "CREATE INDEX by_x ON parcels (code) WHERE amount < 910115",
    )
    .await;
}

#[tokio::test]
async fn concurrent_index_creation_and_srid_drop_keep_a_consistent_catalog() {
    let db = open_in_memory().await;
    exec(&db, "CREATE COLLECTION parcels").await;
    exec(&db, &define_sql(910_116)).await;
    let (created, dropped) = tokio::join!(
        db.execute_sql(
            "CREATE INDEX by_x ON parcels (code) WHERE ST_X(ST_Transform(loc, 910116)) > 0",
            &[],
        ),
        db.execute_sql("DROP SPATIAL_REF_SYS 910116", &[]),
    );
    match (created, dropped) {
        (Ok(_), Err(error)) => {
            assert_eq!(error.code(), ErrorCode::DEPENDENT_OBJECTS_EXIST, "{error}");
            exec(&db, "DROP INDEX by_x").await;
            exec(&db, "DROP SPATIAL_REF_SYS 910116").await;
        }
        (Err(error), Ok(_)) => {
            assert_eq!(error.code(), ErrorCode::DATA_EXCEPTION, "{error}");
            assert!(
                error.to_string().contains("SRID 910116 was dropped"),
                "{error}"
            );
            exec(&db, "CREATE INDEX by_x ON parcels (code)").await;
        }
        result => panic!("index creation and SRID drop violate catalog ordering: {result:?}"),
    }
}

/// Each refusal carries the code Origin's DDL gives it.
#[tokio::test]
async fn refusals_carry_origin_codes() {
    let db = open_in_memory().await;
    let invalid = [
        "CREATE SPATIAL_REF_SYS 910110 (NAME 'x', PROJ '+proj=bonne')",
        "CREATE SPATIAL_REF_SYS 910110 (NAME 'x', WKT2 'not a CRS')",
        "CREATE SPATIAL_REF_SYS 910110 (NAME 'x', PROJJSON '{\"type\": 1}')",
        "CREATE SPATIAL_REF_SYS 4326 (NAME 'x', PROJ '+proj=longlat +datum=WGS84')",
        "CREATE SPATIAL_REF_SYS 990001 (NAME 'x', PROJ '+proj=longlat +datum=WGS84')",
        "DROP SPATIAL_REF_SYS 4326",
    ];
    for sql in invalid {
        assert_eq!(
            exec_code(&db, sql).await,
            ErrorCode::DATA_EXCEPTION,
            "{sql}"
        );
    }
    assert!(
        db.execute_sql("CREATE SPATIAL_REF_SYS 910110 (NAME 'x')", &[])
            .await
            .is_err(),
        "a statement with no definition is refused"
    );

    assert_eq!(
        exec_code(&db, "DROP SPATIAL_REF_SYS 910110").await,
        ErrorCode::UNDEFINED_OBJECT
    );
    exec(&db, &define_sql(910_110)).await;
    assert_eq!(
        exec_code(&db, &define_sql(910_110)).await,
        ErrorCode::ALREADY_EXISTS
    );
    exec(&db, "DROP SPATIAL_REF_SYS 910110").await;
    assert_eq!(
        exec_code(&db, &define_sql(910_110)).await,
        ErrorCode::ALREADY_EXISTS,
        "a dropped code is never reused"
    );
    assert_eq!(
        exec_code(&db, "DROP SPATIAL_REF_SYS 910110").await,
        ErrorCode::UNDEFINED_OBJECT
    );
}
