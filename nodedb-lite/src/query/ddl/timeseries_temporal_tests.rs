// SPDX-License-Identifier: Apache-2.0
//! Timeseries temporal intent survives DDL and public history reads.

use crate::query::engine::test_engine;
use crate::storage::engine::StorageEngine;
use nodedb_types::Namespace;
use nodedb_types::value::Value;

#[tokio::test]
async fn timeseries_bitemporal_options_persist_engine_and_descriptor_intent() {
    for (sql, expected) in [
        (
            "CREATE TIMESERIES COLLECTION metrics WITH (bitemporal=true)",
            true,
        ),
        ("CREATE TIMESERIES metrics BITEMPORAL", true),
        (
            "CREATE TIMESERIES COLLECTION metrics WITH (bitemporal=false)",
            false,
        ),
        (
            "CREATE TIMESERIES COLLECTION metrics WITH (note='bitemporal=true')",
            false,
        ),
        (
            "CREATE COLLECTION metrics (time TIMESTAMP NOT NULL, value BIGINT) WITH (engine='timeseries', bitemporal=true)",
            true,
        ),
        (
            "CREATE COLLECTION metrics (time TIMESTAMP NOT NULL, value BIGINT) WITH (engine='timeseries', bitemporal=false)",
            false,
        ),
        (
            "CREATE TABLE metrics (time TIMESTAMP NOT NULL, value BIGINT) WITH (engine='timeseries', bitemporal=true)",
            true,
        ),
    ] {
        let engine = test_engine().await;
        engine
            .execute_sql(sql)
            .await
            .unwrap_or_else(|error| panic!("{sql}: {error}"));
        assert_eq!(
            engine
                .columnar
                .is_bitemporal("metrics")
                .expect("columnar metadata"),
            expected,
            "{sql}"
        );
        let bytes = engine
            .storage
            .get(Namespace::Meta, b"collection:metrics")
            .await
            .expect("metadata read")
            .expect("metadata");
        let meta: crate::nodedb::collection::ddl::CollectionMeta =
            sonic_rs::from_slice(&bytes).expect("metadata decode");
        assert_eq!(meta.bitemporal, expected, "{sql}");
        let descriptor: nodedb_types::sync::wire::CollectionDescriptor =
            sonic_rs::from_str(meta.descriptor_json.as_deref().expect("descriptor"))
                .expect("descriptor decode");
        assert_eq!(descriptor.bitemporal, expected, "{sql}");
        assert_eq!(descriptor.name, "metrics");
        assert_eq!(
            descriptor
                .fields
                .iter()
                .map(|(name, _)| name.as_str())
                .collect::<Vec<_>>(),
            ["time", "value"]
        );
    }
}

#[tokio::test]
async fn timeseries_history_keeps_public_ids_and_hides_private_identity() {
    let engine = test_engine().await;
    engine.execute_sql("CREATE TIMESERIES COLLECTION metrics (time TIMESTAMP NOT NULL, id TEXT, value BIGINT) WITH (bitemporal=true)")
        .await.expect("create");
    engine.execute_sql("INSERT INTO metrics (time, id, value) VALUES ('2024-01-01 00:00:00', 'same', 10), ('2024-01-01 00:00:00', 'same', 20)")
        .await.expect("insert");
    let all = engine
        .execute_sql("SELECT * FROM metrics AS OF SYSTEM TIME NULL ORDER BY value")
        .await
        .expect("history");
    assert_eq!(
        all.columns,
        [
            "_ts_system",
            "_ts_valid_from",
            "_ts_valid_until",
            "time",
            "id",
            "value"
        ]
    );
    assert_eq!(all.rows.len(), 2);
    assert_eq!(all.rows[0][4], Value::String("same".into()));
    assert_eq!(all.rows[1][4], Value::String("same".into()));
    assert_eq!(all.rows[0][5], Value::Integer(10));
    assert_eq!(all.rows[1][5], Value::Integer(20));
    for row in &all.rows {
        // `_ts_system` reads as epoch milliseconds, after 2020-01-01.
        assert!(matches!(row[0], Value::Integer(ms) if ms > 1_577_836_800_000));
    }
}
