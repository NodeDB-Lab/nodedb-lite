// SPDX-License-Identifier: Apache-2.0

//! Schema inference (`'any'`) for local schemaless document writes,
//! deferred transaction commits, and `descriptor_version` tracking.

use std::sync::Arc;

use nodedb_client::NodeDb;
use nodedb_lite::nodedb::CollectionMeta;
use nodedb_lite::storage::engine::StorageEngine;
use nodedb_lite::sync::SyncDelegate;
use nodedb_lite::{BatchItem, NodeDbLite, PagedbStorageMem};
use nodedb_types::Namespace;
use nodedb_types::collection::CollectionType;
use nodedb_types::collection_config::{PartitionStrategy, PrimaryEngine, VectorPrimaryConfig};
use nodedb_types::document::Document;
use nodedb_types::error::ErrorCode;
use nodedb_types::id::DatabaseId;
use nodedb_types::sync::wire::CollectionDescriptor;
use nodedb_types::value::Value;

type Db = Arc<NodeDbLite<PagedbStorageMem>>;

async fn open_db() -> Db {
    let storage = PagedbStorageMem::open_in_memory()
        .await
        .expect("open storage");
    NodeDbLite::open(storage).await.expect("open NodeDbLite")
}

async fn exec(db: &Db, sql: &str) {
    db.execute_sql(sql, &[])
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
}

async fn stored_meta(db: &Db, name: &str) -> Option<CollectionMeta> {
    db.list_collections()
        .await
        .expect("list_collections")
        .into_iter()
        .find(|m| m.name == name)
}

fn schema_version(db: &Db, name: &str) -> Option<u64> {
    let delegate: Arc<dyn SyncDelegate> = db.clone();
    delegate.collection_schema_versions().get(name).copied()
}

fn pair(k: &str, v: &str) -> (String, String) {
    (k.to_owned(), v.to_owned())
}

#[tokio::test]
async fn object_literal_insert_infers_any_and_allows_mixed_types() {
    let db = open_db().await;
    exec(&db, "CREATE COLLECTION lit").await;
    let initial = stored_meta(&db, "lit").await.expect("meta");
    assert_eq!(initial.descriptor_version, 1);
    assert!(initial.fields.is_empty());

    exec(&db, "INSERT INTO lit { id: '1', tag: 'abc', n: 5 }").await;
    let after_first = stored_meta(&db, "lit").await.expect("meta");
    assert_eq!(
        after_first.fields,
        vec![pair("n", "any"), pair("tag", "any")]
    );
    assert_eq!(after_first.descriptor_version, 2);
    assert_eq!(schema_version(&db, "lit"), Some(2));

    // Repeat write with different types succeeds with no 22P02 and no version bump.
    exec(&db, "INSERT INTO lit { id: '2', tag: 7, n: 'x' }").await;
    let after_second = stored_meta(&db, "lit").await.expect("meta");
    assert_eq!(after_second.fields, after_first.fields);
    assert_eq!(after_second.descriptor_version, 2);

    let tags = db
        .execute_sql("SELECT id FROM lit WHERE tag = 'abc'", &[])
        .await
        .expect("string cmp on inferred tag");
    assert_eq!(tags.rows, vec![vec![Value::String("1".into())]]);
    let nums = db
        .execute_sql("SELECT id FROM lit WHERE tag = 7", &[])
        .await
        .expect("int cmp on inferred tag");
    assert_eq!(nums.rows, vec![vec![Value::String("2".into())]]);
    let mixed = db
        .execute_sql("SELECT id FROM lit WHERE n > 'a'", &[])
        .await
        .expect("mixed comparison passes without 22P02");
    assert_eq!(mixed.rows, vec![vec![Value::String("2".into())]]);
    db.shutdown().await;
}

#[tokio::test]
async fn declared_columns_stay_enforced_beside_inferred_any_fields() {
    let db = open_db().await;
    exec(&db, "CREATE COLLECTION mixed (id TEXT PRIMARY KEY, n INT)").await;
    exec(&db, "INSERT INTO mixed { id: '1', n: 5, extra: 'ok' }").await;

    let meta = stored_meta(&db, "mixed").await.expect("meta");
    assert_eq!(
        meta.fields,
        vec![
            pair("id", "TEXT PRIMARY KEY"),
            pair("n", "INT"),
            pair("extra", "any"),
        ]
    );
    assert_eq!(meta.descriptor_version, 2);

    // Inferred field accepts mixed types while declared INT remains enforced.
    exec(&db, "INSERT INTO mixed { id: '2', n: 9, extra: 42 }").await;
    assert_eq!(
        stored_meta(&db, "mixed")
            .await
            .expect("meta")
            .descriptor_version,
        2
    );

    let bad_insert = db
        .execute_sql(
            "INSERT INTO mixed { id: 'bad', n: 'nope', unstored: 1 }",
            &[],
        )
        .await
        .expect_err("invalid declared INT must fail");
    assert_eq!(bad_insert.code(), ErrorCode::INVALID_TEXT_REPRESENTATION);
    let after_fail = stored_meta(&db, "mixed").await.expect("meta");
    assert!(!after_fail.fields.iter().any(|(name, _)| name == "unstored"));
    assert_eq!(after_fail.descriptor_version, 2);

    let bad_cmp = db
        .execute_sql("SELECT id FROM mixed WHERE n > 'abc'", &[])
        .await
        .expect_err("declared INT comparison must fail with 22P02");
    assert_eq!(bad_cmp.code(), ErrorCode::INVALID_TEXT_REPRESENTATION);

    let ok_cmp = db
        .execute_sql("SELECT id FROM mixed WHERE extra > 'a'", &[])
        .await
        .expect("inferred any column filters without 22P02");
    assert_eq!(ok_cmp.rows, vec![vec![Value::String("1".into())]]);
    db.shutdown().await;
}

#[tokio::test]
async fn noop_and_repeat_writes_do_not_bump_descriptor_version() {
    let db = open_db().await;
    exec(&db, "CREATE COLLECTION noop WITH (bitemporal=true)").await;
    exec(
        &db,
        "INSERT INTO noop (id, tag, _ts_valid_from) VALUES ('1', 'a', 100)",
    )
    .await;
    let first = stored_meta(&db, "noop").await.expect("meta");
    assert_eq!(first.fields, vec![pair("tag", "any")]);
    assert_eq!(first.descriptor_version, 2);

    exec(&db, "INSERT INTO noop (id, tag) VALUES ('2', 'b')").await;
    exec(&db, "UPDATE noop SET ghost = 1 WHERE id = 'missing'").await;
    exec(
        &db,
        "INSERT INTO noop (id, skipped) VALUES ('1', 'x') ON CONFLICT DO NOTHING",
    )
    .await;
    exec(&db, "DELETE FROM noop WHERE id = 'missing'").await;
    exec(&db, "DELETE FROM noop WHERE id = '1'").await;

    let final_meta = stored_meta(&db, "noop").await.expect("meta");
    assert_eq!(final_meta.fields, vec![pair("tag", "any")]);
    assert_eq!(final_meta.descriptor_version, 2);
    assert_eq!(schema_version(&db, "noop"), Some(2));
    db.shutdown().await;
}

async fn seed_vector_primary(storage: &PagedbStorageMem, name: &str) {
    let fields = vec![pair("id", "string"), pair("embedding", "vector")];
    let descriptor = CollectionDescriptor {
        tenant_id: 1,
        database_id: DatabaseId::DEFAULT,
        name: name.into(),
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
        name: name.into(),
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
    storage
        .put(
            Namespace::Meta,
            format!("collection:{name}").as_bytes(),
            &sonic_rs::to_vec(&meta).expect("meta"),
        )
        .await
        .expect("put vp meta");
}

#[tokio::test]
async fn local_schemaless_apis_infer_while_non_schemaless_and_derived_do_not() {
    let storage = PagedbStorageMem::open_in_memory()
        .await
        .expect("open storage");
    seed_vector_primary(&storage, "vp_coll").await;
    let db = NodeDbLite::open(storage).await.expect("open");

    // Implicit document_put creates metadata at version 2.
    let mut impl_doc = Document::new("d1");
    impl_doc.set("body", Value::String("hello".into()));
    db.document_put("impl_docs", impl_doc).await.expect("put");
    let impl_meta = stored_meta(&db, "impl_docs").await.expect("impl meta");
    assert_eq!(impl_meta.fields, vec![pair("body", "any")]);
    assert_eq!(impl_meta.descriptor_version, 2);

    // document_put_with_valid_time on bitemporal collection.
    exec(&db, "CREATE COLLECTION vt_docs WITH (bitemporal=true)").await;
    let mut vt_doc = Document::new("v1");
    vt_doc.set("vt_tag", Value::String("t".into()));
    db.document_put_with_valid_time("vt_docs", vt_doc, Some(100), Some(200))
        .await
        .expect("vt put");
    let vt_meta = stored_meta(&db, "vt_docs").await.expect("vt meta");
    assert_eq!(vt_meta.fields, vec![pair("vt_tag", "any")]);
    assert_eq!(vt_meta.descriptor_version, 2);

    // document_put_with_vector infers doc fields only (not embedding_dim).
    exec(&db, "CREATE COLLECTION vec_docs").await;
    let mut vdoc = Document::new("vd1");
    vdoc.set("title", Value::String("v".into()));
    db.document_put_with_vector("vec_docs", vdoc, "vec_side", "vd1", &[1.0, 0.0])
        .await
        .expect("put_with_vector");
    let vmeta = stored_meta(&db, "vec_docs").await.expect("vec_docs meta");
    assert_eq!(vmeta.fields, vec![pair("title", "any")]);
    assert_eq!(vmeta.descriptor_version, 2);
    let side = stored_meta(&db, "vec_side").await.expect("vec_side");
    assert!(side.fields.is_empty());
    assert_eq!(side.descriptor_version, 1);

    // document_put_with_vector_batch_impl infers doc fields across items.
    exec(&db, "CREATE COLLECTION batch_docs").await;
    let mut b1 = Document::new("b1");
    b1.set("author", Value::String("ada".into()));
    let mut b2 = Document::new("b2");
    b2.set("author", Value::String("bob".into()));
    b2.set("score", Value::Integer(10));
    let emb = [0.5_f32, 0.5];
    db.document_put_with_vector_batch_impl(&[
        BatchItem {
            doc_collection: "batch_docs",
            doc: b1,
            vector_collection: "batch_side",
            id: "b1",
            embedding: Some(&emb),
        },
        BatchItem {
            doc_collection: "batch_docs",
            doc: b2,
            vector_collection: "batch_side",
            id: "b2",
            embedding: None,
        },
    ])
    .await
    .expect("batch");
    let bmeta = stored_meta(&db, "batch_docs").await.expect("batch meta");
    assert_eq!(
        bmeta.fields,
        vec![pair("author", "any"), pair("score", "any")]
    );
    assert_eq!(bmeta.descriptor_version, 2);

    // copy_from_ndjson ignores empty input, infers fields on non-empty input.
    exec(&db, "CREATE COLLECTION ndjson_docs").await;
    assert_eq!(
        db.copy_from_ndjson("ndjson_docs", "   \n").await.unwrap(),
        0
    );
    assert_eq!(
        stored_meta(&db, "ndjson_docs")
            .await
            .unwrap()
            .descriptor_version,
        1
    );
    db.copy_from_ndjson(
        "ndjson_docs",
        "{\"id\":\"n1\",\"city\":\"KL\"}\n{\"id\":\"n2\",\"pop\":10}\n",
    )
    .await
    .expect("ndjson");
    let nmeta = stored_meta(&db, "ndjson_docs").await.expect("ndjson meta");
    assert_eq!(nmeta.fields, vec![pair("city", "any"), pair("pop", "any")]);
    assert_eq!(nmeta.descriptor_version, 2);

    // WITH (crdt=true) infers 'any' fields.
    exec(&db, "CREATE COLLECTION crdt_docs WITH (crdt=true)").await;
    exec(&db, "INSERT INTO crdt_docs { id: 'c1', label: 'ok' }").await;
    let cmeta = stored_meta(&db, "crdt_docs").await.expect("crdt meta");
    assert_eq!(cmeta.fields, vec![pair("label", "any")]);
    assert_eq!(cmeta.descriptor_version, 2);

    // Non-schemaless and vector-sidecar/vector-primary paths must not infer.
    let mut overlay_meta = Document::new("o1");
    overlay_meta.set("topic", Value::String("ml".into()));
    db.vector_insert("vec_overlay", "o1", &[1.0, 0.0], Some(overlay_meta))
        .await
        .expect("vector_insert");
    let ometa = stored_meta(&db, "vec_overlay").await.expect("overlay");
    assert!(ometa.fields.is_empty());
    assert_eq!(ometa.descriptor_version, 1);

    exec(
        &db,
        "CREATE TABLE strict_t (id INT PRIMARY KEY, body TEXT) WITH (engine='strict')",
    )
    .await;
    exec(&db, "INSERT INTO strict_t (id, body) VALUES (1, 'hi')").await;
    assert!(stored_meta(&db, "strict_t").await.is_none());

    exec(
        &db,
        "CREATE COLLECTION col_t (id INT PRIMARY KEY, v INT) WITH (engine='columnar')",
    )
    .await;
    exec(&db, "INSERT INTO col_t (id, v) VALUES (1, 10)").await;
    let col_meta = stored_meta(&db, "col_t").await.expect("col meta");
    assert_eq!(
        col_meta.fields,
        vec![pair("id", "BIGINT"), pair("v", "BIGINT")]
    );
    assert_eq!(col_meta.descriptor_version, 1);

    exec(
        &db,
        "CREATE COLLECTION kv_t (k TEXT PRIMARY KEY, val TEXT) WITH (engine='kv')",
    )
    .await;
    exec(&db, "INSERT INTO kv_t (k, val) VALUES ('a', 'b')").await;
    let kv_meta = stored_meta(&db, "kv_t").await.expect("kv meta");
    assert_eq!(kv_meta.fields, vec![pair("k", "TEXT"), pair("val", "TEXT")]);
    assert_eq!(kv_meta.descriptor_version, 1);

    let mut vp_doc = Document::new("v1");
    vp_doc.set("side", Value::String("x".into()));
    db.vector_insert("vp_coll", "v1", &[1.0, 0.0], Some(vp_doc))
        .await
        .expect("vp insert");
    let vp_meta = stored_meta(&db, "vp_coll").await.expect("vp meta");
    assert_eq!(
        vp_meta.fields,
        vec![pair("id", "string"), pair("embedding", "vector")]
    );
    assert_eq!(vp_meta.descriptor_version, 1);
    db.shutdown().await;
}

#[tokio::test]
async fn transaction_defers_inference_and_honors_savepoints_and_rollbacks() {
    let db = open_db().await;
    exec(&db, "CREATE COLLECTION tx_sql").await;
    exec(&db, "CREATE COLLECTION tx_api").await;

    // Deferred COMMIT: invisible before COMMIT, single version bump after.
    {
        let mut session = db.session();
        session.execute_sql("BEGIN", &[]).await.unwrap();
        session
            .execute_sql("INSERT INTO tx_sql { id: '1', alpha: 'a' }", &[])
            .await
            .unwrap();
        session
            .execute_sql("INSERT INTO tx_sql { id: '2', beta: 2 }", &[])
            .await
            .unwrap();
        let mid = stored_meta(&db, "tx_sql").await.expect("mid");
        assert!(mid.fields.is_empty());
        assert_eq!(mid.descriptor_version, 1);
        assert_eq!(schema_version(&db, "tx_sql"), Some(1));
        session.execute_sql("COMMIT", &[]).await.unwrap();
    }
    let committed = stored_meta(&db, "tx_sql").await.expect("committed");
    assert_eq!(
        committed.fields,
        vec![pair("alpha", "any"), pair("beta", "any")]
    );
    assert_eq!(committed.descriptor_version, 2);
    assert_eq!(schema_version(&db, "tx_sql"), Some(2));

    // ROLLBACK discards inferred fields.
    {
        let mut session = db.session();
        session.execute_sql("BEGIN", &[]).await.unwrap();
        session
            .execute_sql("INSERT INTO tx_sql { id: '3', gamma: true }", &[])
            .await
            .unwrap();
        session.execute_sql("ROLLBACK", &[]).await.unwrap();
    }
    let after_rb = stored_meta(&db, "tx_sql").await.expect("after_rb");
    assert_eq!(after_rb.fields, committed.fields);
    assert_eq!(after_rb.descriptor_version, 2);

    // SAVEPOINT + ROLLBACK TO SAVEPOINT keeps pre-savepoint fields only.
    {
        let mut session = db.session();
        session.execute_sql("BEGIN", &[]).await.unwrap();
        session
            .execute_sql("INSERT INTO tx_sql { id: '4', kept: 1 }", &[])
            .await
            .unwrap();
        session.execute_sql("SAVEPOINT sp1", &[]).await.unwrap();
        session
            .execute_sql("INSERT INTO tx_sql { id: '5', dropped: 2 }", &[])
            .await
            .unwrap();
        session
            .execute_sql("ROLLBACK TO SAVEPOINT sp1", &[])
            .await
            .unwrap();
        session.execute_sql("COMMIT", &[]).await.unwrap();
    }
    let after_sp = stored_meta(&db, "tx_sql").await.expect("after_sp");
    assert_eq!(
        after_sp.fields,
        vec![
            pair("alpha", "any"),
            pair("beta", "any"),
            pair("kept", "any")
        ]
    );
    assert_eq!(after_sp.descriptor_version, 3);

    // Rust Transaction::document_put defers until commit and honors rollback.
    let mut txn = db.begin();
    let mut doc = Document::new("t1");
    doc.set("api_field", Value::String("v".into()));
    txn.document_put("tx_api", doc).await.unwrap();
    let api_mid = stored_meta(&db, "tx_api").await.expect("api_mid");
    assert!(api_mid.fields.is_empty());
    assert_eq!(api_mid.descriptor_version, 1);
    txn.commit().await.unwrap();
    let api_done = stored_meta(&db, "tx_api").await.expect("api_done");
    assert_eq!(api_done.fields, vec![pair("api_field", "any")]);
    assert_eq!(api_done.descriptor_version, 2);

    let mut txn_rb = db.begin();
    let mut rb_doc = Document::new("t2");
    rb_doc.set("discarded", Value::Integer(9));
    txn_rb.document_put("tx_api", rb_doc).await.unwrap();
    txn_rb.rollback().await.unwrap();
    let api_after_rb = stored_meta(&db, "tx_api").await.expect("api_after_rb");
    assert_eq!(api_after_rb.fields, vec![pair("api_field", "any")]);
    assert_eq!(api_after_rb.descriptor_version, 2);

    db.shutdown().await;
}
