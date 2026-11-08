// SPDX-License-Identifier: Apache-2.0
//! Parsed creation intent controls persisted engine schemas.

use nodedb_types::Namespace;
use nodedb_types::columnar::schema::BITEMPORAL_RESERVED_COLUMNS;

use crate::error::LiteError;
use crate::query::engine::test_engine;
use crate::storage::engine::StorageEngine;

#[tokio::test]
async fn strict_creation_preserves_parsed_intent_and_identity() {
    for (sql, temporal, key) in [
        (
            "CREATE COLLECTION records (id BIGINT PRIMARY KEY, value TEXT) WITH (storage='strict', bitemporal=true)",
            true,
            "id",
        ),
        (
            "CREATE TABLE records (id BIGINT PRIMARY KEY, value TEXT) WITH (bitemporal=true)",
            true,
            "id",
        ),
        (
            "CREATE TABLE records (value TEXT) BITEMPORAL",
            true,
            "_rowid",
        ),
        (
            "CREATE TABLE records (value TEXT) WITH (bitemporal=false)",
            false,
            "_rowid",
        ),
        (
            "CREATE TABLE records (id BIGINT PRIMARY KEY, enabled BOOL DEFAULT TRUE)",
            false,
            "id",
        ),
        (
            "CREATE COLLECTION records (value TEXT) WITH (storage='strict')",
            false,
            "_rowid",
        ),
    ] {
        let engine = test_engine().await;
        engine
            .execute_sql(sql)
            .await
            .unwrap_or_else(|error| panic!("{sql}: {error}"));
        let schema = engine.strict.schema("records").expect("schema");
        assert_eq!(schema.bitemporal, temporal, "{sql}");
        assert_eq!(schema.columns[if temporal { 3 } else { 0 }].name, key);
        assert!(schema.columns[if temporal { 3 } else { 0 }].primary_key);
        for (index, reserved) in BITEMPORAL_RESERVED_COLUMNS.iter().enumerate() {
            if temporal {
                assert_eq!(schema.columns[index].name, *reserved);
                assert!(!schema.columns[index].nullable);
            } else {
                assert!(!schema.columns.iter().any(|column| column.name == *reserved));
            }
        }
        let restored =
            crate::engine::strict::StrictEngine::restore(std::sync::Arc::clone(&engine.storage))
                .await
                .expect("restore");
        assert_eq!(
            restored.schema("records").expect("persisted schema"),
            schema
        );
    }
}

#[tokio::test]
async fn temporal_constructor_preserves_column_declarations() {
    let engine = test_engine().await;
    let columns = "id SMALLINT PRIMARY KEY, count INTEGER DEFAULT 7, ratio REAL DEFAULT 1.5, amount DECIMAL(9,2) DEFAULT 12.30, shape GEOMETRY DEFAULT 'SRID=4326;POINT(1 2)'";
    for (name, temporal) in [("plain", false), ("temporal", true)] {
        engine
            .execute_sql(&format!(
                "CREATE TABLE {name} ({columns}) WITH (bitemporal={temporal})"
            ))
            .await
            .expect("create declarations");
    }
    let plain = engine.strict.schema("plain").expect("plain schema");
    let temporal = engine.strict.schema("temporal").expect("temporal schema");
    assert_eq!(temporal.columns[3..], plain.columns);
    assert_eq!(temporal.columns[3].declared_type_name(), "SMALLINT");
    assert_eq!(temporal.columns[4].declared_type_name(), "INTEGER");
    assert_eq!(temporal.columns[5].declared_type_name(), "REAL");
    assert_eq!(temporal.columns[6].column_type.to_string(), "DECIMAL(9,2)");
    assert_eq!(
        temporal.columns[7].default.as_deref(),
        Some("'SRID=4326;POINT(1 2)'")
    );
}

#[tokio::test]
async fn columnar_creation_uses_parsed_boolean_and_name() {
    for (sql, name, temporal) in [
        (
            "CREATE COLLECTION records (id BIGINT PRIMARY KEY, enabled BOOL DEFAULT TRUE) WITH (storage='columnar', bitemporal=false)",
            "records",
            false,
        ),
        (
            "CREATE COLLECTION records (id BIGINT PRIMARY KEY) WITH storage='columnar' BITEMPORAL",
            "records",
            true,
        ),
        (
            "CREATE TABLE records (id BIGINT PRIMARY KEY) WITH (engine='columnar', bitemporal=true)",
            "records",
            true,
        ),
        (
            "CREATE TABLE records (id BIGINT PRIMARY KEY) WITH (storage='columnar')",
            "records",
            false,
        ),
        (
            "CREATE COLLECTION \"bitemporal true\" (id BIGINT PRIMARY KEY, note TEXT DEFAULT 'BITEMPORAL TRUE') WITH (storage='columnar')",
            "bitemporal true",
            false,
        ),
        (
            "CREATE COLLECTION records (id BIGINT PRIMARY KEY, note TEXT DEFAULT 'BITEMPORAL TRUE') WITH (storage='columnar', bitemporal=false)",
            "records",
            false,
        ),
    ] {
        let engine = test_engine().await;
        engine
            .execute_sql(sql)
            .await
            .unwrap_or_else(|error| panic!("{sql}: {error}"));
        assert!(
            engine
                .columnar
                .schema(name)
                .expect("columnar metadata")
                .is_some(),
            "{sql}"
        );
        assert_eq!(
            engine
                .columnar
                .is_bitemporal(name)
                .expect("columnar metadata"),
            temporal,
            "{sql}"
        );
        let bytes = engine
            .storage
            .get(Namespace::Meta, format!("collection:{name}").as_bytes())
            .await
            .expect("metadata read")
            .expect("metadata");
        let meta: crate::nodedb::collection::ddl::CollectionMeta =
            sonic_rs::from_slice(&bytes).expect("metadata decode");
        assert_eq!(meta.bitemporal, temporal, "{sql}");
    }
}

#[tokio::test]
async fn kv_temporal_creation_refuses_before_metadata_mutation() {
    for suffix in [
        "WITH (storage='kv', bitemporal=true)",
        "WITH storage='kv' BITEMPORAL",
    ] {
        let engine = test_engine().await;
        let before = engine
            .storage
            .scan_prefix(Namespace::Meta, b"")
            .await
            .expect("metadata before");
        let error = engine
            .execute_sql(&format!(
                "CREATE TABLE records (id TEXT PRIMARY KEY, value TEXT) {suffix}"
            ))
            .await
            .expect_err("KV temporal refusal");
        assert!(matches!(error, LiteError::Unsupported { .. }), "{error}");
        assert_eq!(
            engine
                .storage
                .scan_prefix(Namespace::Meta, b"")
                .await
                .expect("metadata after"),
            before
        );
        assert!(engine.strict.schema("records").is_none());
        assert!(
            engine
                .columnar
                .schema("records")
                .expect("columnar metadata")
                .is_none()
        );
    }
    for suffix in ["WITH (storage='kv', bitemporal=false)", "WITH storage='kv'"] {
        let engine = test_engine().await;
        engine
            .execute_sql(&format!(
                "CREATE TABLE records (id TEXT PRIMARY KEY, value TEXT) {suffix}"
            ))
            .await
            .expect("plain KV creation");
        assert!(
            engine
                .storage
                .get(Namespace::Meta, b"collection:records")
                .await
                .expect("metadata read")
                .is_some()
        );
    }
}

#[tokio::test]
async fn strict_keyword_names_and_defaults_keep_plain_schema() {
    let engine = test_engine().await;
    engine.execute_sql("CREATE TABLE \"bitemporal true\" (id BIGINT PRIMARY KEY, note TEXT DEFAULT 'BITEMPORAL TRUE', enabled BOOL DEFAULT TRUE) WITH (bitemporal=false)")
        .await.expect("quoted creation");
    let schema = engine
        .strict
        .schema("bitemporal true")
        .expect("canonical quoted name");
    assert!(!schema.bitemporal);
    assert_eq!(schema.columns.len(), 3);
    let error = engine
        .execute_sql("CREATE TABLE \"bitemporal true\" (other TEXT) WITH (bitemporal=true)")
        .await
        .expect_err("duplicate creation");
    assert!(matches!(error, LiteError::BadRequest { .. }));
    assert_eq!(
        engine
            .strict
            .schema("bitemporal true")
            .expect("original schema"),
        schema
    );
}

#[test]
fn conversion_schema_parsing_keeps_plain_constructor() {
    let (name, schema) = super::super::parser::parse_strict_create_sql(
        "CONVERT COLLECTION records TO strict (value TEXT DEFAULT 'BITEMPORAL TRUE')",
    )
    .expect("conversion schema");
    assert_eq!(name, "records");
    assert!(!schema.bitemporal);
    assert_eq!(schema.columns[0].name, "_rowid");
    assert_eq!(
        schema.columns[1].default.as_deref(),
        Some("'BITEMPORAL TRUE'")
    );
}
