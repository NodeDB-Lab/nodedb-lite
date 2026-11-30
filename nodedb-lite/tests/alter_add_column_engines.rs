// SPDX-License-Identifier: Apache-2.0

//! End-to-end `ALTER {TABLE | COLLECTION} ... ADD [COLUMN]` parity across
//! every NodeDB-Lite engine and `DESCRIBE` metadata coverage.

use std::path::Path;
use std::sync::Arc;

use nodedb_client::NodeDb;
use nodedb_lite::nodedb::CollectionMeta;
use nodedb_lite::{
    Encryption, LiteConfig, NodeDbLite, PagedbStorageDefault, PagedbStorageMem, StorageEngine,
};
use nodedb_types::collection::CollectionType;
use nodedb_types::collection_config::{PartitionStrategy, PrimaryEngine, VectorPrimaryConfig};
use nodedb_types::document::Document;
use nodedb_types::error::{ErrorCode, ErrorDetails, NodeDbError};
use nodedb_types::id::DatabaseId;
use nodedb_types::sync::wire::CollectionDescriptor;
use nodedb_types::{KvConfig, Namespace, Value};

type MemDb = Arc<NodeDbLite<PagedbStorageMem>>;
type DiskDb = Arc<NodeDbLite<PagedbStorageDefault>>;

async fn open_mem() -> MemDb {
    let storage = PagedbStorageMem::open_in_memory()
        .await
        .expect("open in-memory storage");
    NodeDbLite::open(storage).await.expect("open NodeDbLite")
}

async fn open_disk(path: &Path) -> DiskDb {
    let storage = PagedbStorageDefault::open(path, Encryption::Plaintext)
        .await
        .expect("open disk storage");
    NodeDbLite::open(storage).await.expect("open disk db")
}

async fn exec<S: StorageEngine>(db: &NodeDbLite<S>, sql: &str) {
    db.execute_sql(sql, &[])
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
}

async fn failure<S: StorageEngine>(db: &NodeDbLite<S>, sql: &str) -> NodeDbError {
    db.execute_sql(sql, &[])
        .await
        .err()
        .unwrap_or_else(|| panic!("{sql}: expected failure"))
}

async fn rows<S: StorageEngine>(db: &NodeDbLite<S>, sql: &str) -> Vec<Vec<Value>> {
    db.execute_sql(sql, &[])
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
        .rows
}

async fn stored_meta<S: StorageEngine>(db: &NodeDbLite<S>, name: &str) -> CollectionMeta {
    db.list_collections()
        .await
        .expect("list_collections")
        .into_iter()
        .find(|m| m.name == name)
        .unwrap_or_else(|| panic!("collection meta missing for '{name}'"))
}

async fn seed_vector_primary<S: StorageEngine>(db: &NodeDbLite<S>, name: &str) {
    let fields = vec![
        ("id".to_string(), "string".to_string()),
        ("embedding".to_string(), "vector".to_string()),
    ];
    let descriptor = CollectionDescriptor {
        tenant_id: 1,
        database_id: DatabaseId::DEFAULT,
        name: name.to_string(),
        collection_type: CollectionType::document(),
        bitemporal: false,
        crdt: false,
        fields: fields.clone(),
        primary: PrimaryEngine::Vector,
        vector_primary: Some(VectorPrimaryConfig {
            vector_field: "embedding".into(),
            dim: 2,
            ..Default::default()
        }),
        partition_strategy: PartitionStrategy::CollectionHomed,
        declared_primary_key: vec!["id".into()],
        descriptor_version: 1,
        added_columns: Vec::new(),
    };
    let meta = CollectionMeta {
        name: name.to_string(),
        collection_type: "document".into(),
        created_at_ms: 0,
        fields,
        config_json: None,
        descriptor_json: Some(sonic_rs::to_string(&descriptor).expect("descriptor")),
        bitemporal: false,
        crdt: false,
        descriptor_version: 1,
        type_guards: Vec::new(),
    };
    db.storage()
        .put(
            Namespace::Meta,
            format!("collection:{name}").as_bytes(),
            &sonic_rs::to_vec(&meta).expect("meta"),
        )
        .await
        .expect("seed vector-primary meta");
}

#[tokio::test]
async fn schemaless_alter_add_column_coercion_default_generated_describe_and_reopen() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("schemaless_alter.db");

    {
        let db = open_disk(&path).await;
        exec(
            &db,
            "CREATE COLLECTION docs (id TEXT PRIMARY KEY, price INT)",
        )
        .await;
        exec(&db, "INSERT INTO docs (id, price) VALUES ('old', 5)").await;

        exec(&db, "ALTER TABLE docs ADD COLUMN r REAL;").await;
        exec(&db, "ALTER COLLECTION docs ADD note TEXT DEFAULT 'n/a'").await;
        exec(
            &db,
            "ALTER COLLECTION docs ADD COLUMN doubled INT GENERATED ALWAYS AS (price * 2);",
        )
        .await;
        exec(&db, "ALTER TABLE docs ADD COLUMN payload any").await;

        exec(&db, "INSERT INTO docs (id, price, r) VALUES ('new', 7, 2)").await;

        assert_eq!(
            rows(&db, "SELECT r, note, doubled FROM docs WHERE id = 'new'").await,
            vec![vec![
                Value::Float(2.0),
                Value::String("n/a".into()),
                Value::Integer(14),
            ]]
        );
        assert_eq!(
            rows(&db, "SELECT note FROM docs WHERE id = 'old'").await,
            vec![vec![Value::Null]]
        );

        let write_gen = failure(
            &db,
            "INSERT INTO docs (id, price, doubled) VALUES ('bad', 1, 99)",
        )
        .await;
        assert_eq!(
            write_gen.code(),
            ErrorCode::CONSTRAINT_VIOLATION,
            "{write_gen}"
        );
        assert!(matches!(
            write_gen.details(),
            ErrorDetails::ConstraintViolation { constraint, .. } if constraint == "generated_always"
        ));

        let upd_gen = failure(&db, "UPDATE docs SET doubled = 1 WHERE id = 'new'").await;
        assert_eq!(upd_gen.code(), ErrorCode::CONSTRAINT_VIOLATION, "{upd_gen}");

        // Self-cycle and two-column cycle refused.
        let self_cyc = failure(
            &db,
            "ALTER TABLE docs ADD COLUMN cyc INT GENERATED ALWAYS AS (cyc + 1)",
        )
        .await;
        assert_eq!(self_cyc.code(), ErrorCode::BAD_REQUEST, "{self_cyc}");

        exec(
            &db,
            "ALTER TABLE docs ADD COLUMN chain_a INT GENERATED ALWAYS AS (chain_b + 1)",
        )
        .await;
        let mutual_cyc = failure(
            &db,
            "ALTER COLLECTION docs ADD COLUMN chain_b INT GENERATED ALWAYS AS (chain_a + 1)",
        )
        .await;
        assert_eq!(mutual_cyc.code(), ErrorCode::BAD_REQUEST, "{mutual_cyc}");

        // DESCRIBE lists added columns and their declared types.
        let desc = rows(&db, "DESCRIBE docs").await;
        for (field, ty) in [
            ("r", "REAL"),
            ("note", "TEXT"),
            ("doubled", "INT"),
            ("payload", "any"),
        ] {
            assert!(
                desc.iter().any(
                    |r| r[0] == Value::String(field.into()) && r[1] == Value::String(ty.into())
                ),
                "DESCRIBE missing ({field}, {ty}): {desc:?}"
            );
        }

        // Duplicate (case-insensitive), PRIMARY KEY, and SERIAL refusals.
        let dup = failure(&db, "ALTER COLLECTION docs ADD COLUMN NOTE TEXT").await;
        assert_eq!(dup.code(), ErrorCode::ALREADY_EXISTS, "{dup}");

        let pk = failure(&db, "ALTER TABLE docs ADD COLUMN extra_pk INT PRIMARY KEY").await;
        assert_eq!(pk.code(), ErrorCode::SQL_NOT_ENABLED, "{pk}");

        for serial in ["SERIAL", "BIGSERIAL"] {
            let err = failure(&db, &format!("ALTER TABLE docs ADD COLUMN seq {serial}")).await;
            assert_eq!(err.code(), ErrorCode::SQL_NOT_ENABLED, "{err}");
        }

        db.flush().await.expect("flush");
        db.shutdown().await;
    }

    // Reopen preserves REAL coercion and added fields.
    let db = open_disk(&path).await;
    exec(
        &db,
        "INSERT INTO docs (id, price, r) VALUES ('reopen', 3, 4)",
    )
    .await;
    assert_eq!(
        rows(&db, "SELECT r, note, doubled FROM docs WHERE id = 'reopen'").await,
        vec![vec![
            Value::Float(4.0),
            Value::String("n/a".into()),
            Value::Integer(6),
        ]]
    );
    db.shutdown().await;
}

#[tokio::test]
async fn schemaless_crdt_and_implicit_crdt_rules() {
    let db = open_mem().await;
    exec(
        &db,
        "CREATE COLLECTION crdt_docs (id TEXT PRIMARY KEY, price INT) WITH (crdt=true)",
    )
    .await;

    let gen_err = failure(
        &db,
        "ALTER COLLECTION crdt_docs ADD COLUMN doubled INT GENERATED ALWAYS AS (price * 2)",
    )
    .await;
    assert_eq!(gen_err.code(), ErrorCode::SQL_NOT_ENABLED, "{gen_err}");
    exec(&db, "ALTER COLLECTION crdt_docs ADD COLUMN note TEXT").await;

    // Implicit CRDT-only collection with only `id` (no CollectionMeta yet).
    db.document_put("impl_crdt", Document::new("d1"))
        .await
        .expect("document_put");
    assert!(
        db.storage()
            .get(Namespace::Meta, b"collection:impl_crdt")
            .await
            .expect("get meta")
            .is_none()
    );
    exec(&db, "ALTER COLLECTION impl_crdt ADD COLUMN r REAL").await;
    exec(&db, "INSERT INTO impl_crdt (id, r) VALUES ('d2', 3)").await;
    assert_eq!(
        rows(&db, "SELECT r FROM impl_crdt WHERE id = 'd2'").await,
        vec![vec![Value::Float(3.0)]]
    );
    let desc = rows(&db, "DESCRIBE impl_crdt").await;
    assert!(
        desc.iter()
            .any(|r| r[0] == Value::String("r".into()) && r[1] == Value::String("REAL".into())),
        "DESCRIBE implicit CRDT missing r REAL: {desc:?}"
    );
}

#[tokio::test]
async fn kv_alter_add_column_bumps_versions_reads_null_and_rejects_invalid() {
    let db = open_mem().await;
    exec(
        &db,
        "CREATE COLLECTION cache (key TEXT PRIMARY KEY, label TEXT) WITH (engine='kv')",
    )
    .await;
    exec(&db, "INSERT INTO cache (key, label) VALUES ('k1', 'alpha')").await;

    exec(&db, "ALTER COLLECTION cache ADD COLUMN note TEXT").await;
    exec(
        &db,
        "INSERT INTO cache (key, label, note) VALUES ('k2', 'beta', 'added')",
    )
    .await;

    assert_eq!(
        rows(&db, "SELECT key, label, note FROM cache ORDER BY key").await,
        vec![
            vec![
                Value::String("k1".into()),
                Value::String("alpha".into()),
                Value::Null,
            ],
            vec![
                Value::String("k2".into()),
                Value::String("beta".into()),
                Value::String("added".into()),
            ],
        ]
    );

    let meta = stored_meta(&db, "cache").await;
    assert_eq!(meta.descriptor_version, 2);
    let cfg: KvConfig =
        sonic_rs::from_str(meta.config_json.as_deref().expect("config_json")).expect("kv config");
    assert_eq!(cfg.schema.version, 2);
    let added = cfg
        .schema
        .columns
        .iter()
        .find(|c| c.name == "note")
        .expect("note column");
    assert_eq!(added.added_at_version, 2);

    let desc = rows(&db, "DESCRIBE cache").await;
    assert!(
        desc.iter()
            .any(|r| r[0] == Value::String("note".into()) && r[1] == Value::String("TEXT".into())),
        "DESCRIBE kv missing note: {desc:?}"
    );

    let dup = failure(&db, "ALTER TABLE cache ADD COLUMN NOTE TEXT").await;
    assert_eq!(dup.code(), ErrorCode::ALREADY_EXISTS, "{dup}");

    let pk = failure(&db, "ALTER COLLECTION cache ADD COLUMN k2 TEXT PRIMARY KEY").await;
    assert_eq!(pk.code(), ErrorCode::SQL_NOT_ENABLED, "{pk}");

    let gen_err = failure(
        &db,
        "ALTER TABLE cache ADD COLUMN g TEXT GENERATED ALWAYS AS (label)",
    )
    .await;
    assert_eq!(gen_err.code(), ErrorCode::SQL_NOT_ENABLED, "{gen_err}");

    let ser = failure(&db, "ALTER TABLE cache ADD COLUMN seq SERIAL").await;
    assert_eq!(ser.code(), ErrorCode::SQL_NOT_ENABLED, "{ser}");
}

#[tokio::test]
async fn strict_missing_or_corrupt_schema_returns_internal() {
    let db = open_mem().await;
    exec(
        &db,
        "CREATE TABLE strict_ok (id BIGINT PRIMARY KEY, name TEXT)",
    )
    .await;
    exec(&db, "ALTER COLLECTION strict_ok ADD COLUMN note TEXT").await;

    // Missing strict_schema:{name}.
    exec(
        &db,
        "CREATE TABLE strict_missing (id BIGINT PRIMARY KEY, name TEXT)",
    )
    .await;
    db.storage()
        .delete(Namespace::Meta, b"strict_schema:strict_missing")
        .await
        .expect("delete strict_schema");
    let missing_err = failure(&db, "ALTER TABLE strict_missing ADD COLUMN note TEXT").await;
    assert_eq!(missing_err.code(), ErrorCode::INTERNAL, "{missing_err}");
    assert!(
        missing_err.message().contains("strict_missing"),
        "{missing_err}"
    );

    // Corrupt strict_schema:{name}.
    exec(
        &db,
        "CREATE TABLE strict_corrupt (id BIGINT PRIMARY KEY, name TEXT)",
    )
    .await;
    db.storage()
        .put(
            Namespace::Meta,
            b"strict_schema:strict_corrupt",
            b"not-msgpack",
        )
        .await
        .expect("corrupt strict_schema");
    let corrupt_err = failure(&db, "ALTER COLLECTION strict_corrupt ADD COLUMN note TEXT").await;
    assert_eq!(corrupt_err.code(), ErrorCode::INTERNAL, "{corrupt_err}");
    assert!(
        corrupt_err.message().contains("strict_corrupt"),
        "{corrupt_err}"
    );
}

#[tokio::test]
async fn unsupported_engines_missing_collection_and_guards() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("guards.db");
    let db = open_disk(&path).await;

    exec(
        &db,
        "CREATE COLLECTION col_tbl (id BIGINT PRIMARY KEY, v INT) WITH (engine='columnar')",
    )
    .await;
    exec(
        &db,
        "CREATE TIMESERIES COLLECTION ts_tbl (ts TIMESTAMP NOT NULL, v FLOAT64)",
    )
    .await;
    exec(
        &db,
        "CREATE COLLECTION sp_tbl (id BIGINT PRIMARY KEY, loc GEOMETRY) \
         WITH (engine='columnar', profile='spatial')",
    )
    .await;
    seed_vector_primary(&db, "vp_tbl").await;
    exec(
        &db,
        "CREATE ARRAY arr_tbl DIMS (x INT64 [0..15]) ATTRS (v INT64) TILE_EXTENTS (4)",
    )
    .await;
    exec(&db, "CREATE COLLECTION docs_tbl (id TEXT PRIMARY KEY)").await;

    for (coll, engine) in [
        ("col_tbl", "columnar"),
        ("ts_tbl", "timeseries"),
        ("sp_tbl", "spatial"),
        ("vp_tbl", "vector-primary"),
        ("arr_tbl", "array"),
    ] {
        for verb in ["TABLE", "COLLECTION"] {
            let err = failure(&db, &format!("ALTER {verb} {coll} ADD COLUMN extra TEXT")).await;
            assert_eq!(
                err.code(),
                ErrorCode::SQL_NOT_ENABLED,
                "{coll}/{verb}: {err}"
            );
            assert!(
                err.message().contains(engine),
                "{coll}/{verb} error must name '{engine}': {err}"
            );
        }
    }

    for verb in ["TABLE", "COLLECTION"] {
        let missing = failure(
            &db,
            &format!("ALTER {verb} no_such_tbl ADD COLUMN extra TEXT"),
        )
        .await;
        assert_eq!(missing.code(), ErrorCode::COLLECTION_NOT_FOUND, "{missing}");
    }

    // Explicit transaction block refuses ALTER ADD COLUMN.
    let mut session = db.session();
    session.execute_sql("BEGIN", &[]).await.expect("BEGIN");
    let txn_err = session
        .execute_sql("ALTER COLLECTION docs_tbl ADD COLUMN x TEXT", &[])
        .await
        .expect_err("ALTER inside txn block must fail");
    assert_eq!(
        txn_err.code(),
        ErrorCode::ACTIVE_SQL_TRANSACTION,
        "{txn_err}"
    );
    session
        .execute_sql("ROLLBACK", &[])
        .await
        .expect("ROLLBACK");
    drop(session);

    db.flush().await.expect("flush");
    db.shutdown().await;

    // Read-only store refuses ALTER ADD COLUMN before executing.
    let ro = NodeDbLite::<PagedbStorageDefault>::open_read_only(
        &path,
        Encryption::Plaintext,
        LiteConfig::default(),
    )
    .await
    .expect("open_read_only");
    for verb in ["TABLE", "COLLECTION"] {
        let ro_err = failure(&ro, &format!("ALTER {verb} docs_tbl ADD COLUMN x TEXT")).await;
        assert_eq!(ro_err.code(), ErrorCode::MIRROR_READ_ONLY, "{ro_err}");
    }
    ro.shutdown().await;
}
