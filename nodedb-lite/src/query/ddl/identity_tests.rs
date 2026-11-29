//! Columnar-family SQL identity and stored-row coverage.

use std::collections::HashSet;
use std::sync::Arc;

use nodedb_types::Value;

use crate::engine::columnar::ColumnarEngine;
use crate::query::engine::{test_engine, test_scoped_memory};

#[tokio::test]
async fn repeated_times_preserve_full_rows_and_stored_identities() {
    let mut engine = test_engine().await;
    #[cfg(not(target_arch = "wasm32"))]
    let outbound = {
        let outbound = Arc::new(
            crate::sync::TimeseriesOutbound::open(Arc::clone(&engine.storage))
                .await
                .expect("queue"),
        );
        Arc::get_mut(&mut engine.columnar)
            .expect("exclusive columnar engine")
            .set_timeseries_outbound(Arc::clone(&outbound));
        outbound
    };
    engine.execute_sql("CREATE TIMESERIES COLLECTION metrics (time TIMESTAMP NOT NULL, host TEXT, cpu FLOAT64)")
        .await.expect("create");
    engine.execute_sql("INSERT INTO metrics (time, host, cpu) VALUES ('2024-01-01 00:00:00', 'a', 1.0), ('2024-01-01 00:00:00', 'b', 2.0), ('2024-01-01 00:00:00', 'c', 3.0)")
        .await.expect("insert");
    let result = engine
        .execute_sql("SELECT * FROM metrics ORDER BY host")
        .await
        .expect("select");
    assert_eq!(result.columns, ["time", "host", "cpu"]);
    assert_eq!(result.rows.len(), 3);
    let stored = engine
        .columnar
        .list_rows("metrics")
        .await
        .expect("stored rows");
    let ids = stored
        .iter()
        .map(|row| match &row[0] {
            Value::String(id) => id.clone(),
            other => panic!("expected string identity, got {other:?}"),
        })
        .collect::<HashSet<_>>();
    assert_eq!(ids.len(), 3);
    for (index, row) in result.rows.iter().enumerate() {
        assert_eq!(row[1], Value::String(["a", "b", "c"][index].into()));
        assert_eq!(row[2], Value::Float((index + 1) as f64));
    }
    #[cfg(not(target_arch = "wasm32"))]
    {
        let queued = outbound.drain_batch(3).await.expect("queued rows");
        assert_eq!(queued.len(), 3);
        let queued_rows = queued
            .iter()
            .flat_map(|(_, batch)| batch.rows.clone())
            .collect::<Vec<_>>();
        assert_eq!(queued_rows, result.rows);
        let tracker = crate::sync::StreamSeqTracker::load(Arc::clone(&engine.storage))
            .await
            .expect("stream tracker");
        let mut identities = Vec::new();
        for (index, (key, batch)) in queued.iter().enumerate() {
            let mut batch = batch.clone();
            let crate::sync::stream_seq::PendingStamp::Ready(seq) = outbound
                .stamp(&tracker, key, &batch)
                .await
                .expect("stamp durable batch")
            else {
                panic!("queued batch retired before registration");
            };
            assert_eq!(seq, index as u64 + 1);
            batch.seq = seq;
            identities.push((batch.batch_id, batch.seq));
            outbound
                .mark_in_flight(&batch)
                .await
                .expect("register durable batch");
        }
        outbound.clear_in_flight().await;
        let retried = outbound.drain_batch(3).await.expect("retry rows");
        assert_eq!(
            retried
                .iter()
                .map(|(_, batch)| (batch.batch_id, batch.seq))
                .collect::<Vec<_>>(),
            identities
        );
        let retried_rows = retried
            .into_iter()
            .flat_map(|(_, batch)| batch.rows)
            .collect::<Vec<_>>();
        assert_eq!(retried_rows, result.rows);
    }
    engine
        .columnar
        .flush_collection("metrics")
        .await
        .expect("flush");
    let restored = ColumnarEngine::restore(
        Arc::clone(&engine.storage),
        test_scoped_memory(&engine.governor, nodedb_mem::EngineId::Columnar),
    )
    .await
    .expect("restore");
    let rows = restored.list_rows("metrics").await.expect("rows");
    assert_eq!(rows.len(), 3);
    let restored_ids = rows
        .iter()
        .map(|row| match &row[0] {
            Value::String(id) => id.clone(),
            other => panic!("expected stored identity, got {other:?}"),
        })
        .collect::<HashSet<_>>();
    assert_eq!(restored_ids, ids);
    #[cfg(not(target_arch = "wasm32"))]
    {
        let reopened = crate::sync::TimeseriesOutbound::open(Arc::clone(&engine.storage))
            .await
            .expect("reopen queue");
        let queued = reopened.drain_batch(3).await.expect("reopened rows");
        let queued_rows = queued
            .into_iter()
            .flat_map(|(_, batch)| batch.rows)
            .collect::<Vec<_>>();
        assert_eq!(queued_rows, result.rows);
    }
}

#[tokio::test]
async fn existing_identity_accepts_supplied_values_and_defaults_omitted_values() {
    let engine = test_engine().await;
    engine
        .execute_sql("CREATE COLLECTION events (id TEXT, message TEXT) WITH storage = 'columnar'")
        .await
        .expect("create");
    engine
        .execute_sql("INSERT INTO events (id, message) VALUES ('supplied', 'first')")
        .await
        .expect("supplied identity");
    engine
        .execute_sql("INSERT INTO events (message) VALUES ('second')")
        .await
        .expect("default identity");
    let rows = engine
        .execute_sql("SELECT * FROM events ORDER BY message")
        .await
        .expect("rows");
    assert_eq!(rows.columns, ["id", "message"]);
    assert_eq!(rows.rows.len(), 2);
    assert_eq!(rows.rows[0][0], Value::String("supplied".into()));
    assert!(matches!(&rows.rows[1][0], Value::String(id) if !id.is_empty() && id != "supplied"));
    engine
        .execute_sql("INSERT INTO events (id, message) VALUES (NULL, 'third')")
        .await
        .expect("implicit NULL identity");
    let rows = engine
        .execute_sql("SELECT id FROM events")
        .await
        .expect("rows");
    assert_eq!(rows.rows.len(), 3);
    assert!(
        rows.rows
            .iter()
            .all(|row| matches!(&row[0], Value::String(id) if !id.is_empty()))
    );
}

#[tokio::test]
async fn declared_identity_keeps_missing_and_null_errors() {
    let engine = test_engine().await;
    engine.execute_sql("CREATE TIMESERIES COLLECTION readings (key BIGINT PRIMARY KEY, time TIMESTAMP NOT NULL, value FLOAT64)")
        .await.expect("create");
    assert!(
        engine
            .execute_sql("INSERT INTO readings (time, value) VALUES ('2024-01-01 00:00:00', 1.0)")
            .await
            .is_err()
    );
    assert!(
        engine
            .execute_sql("INSERT INTO readings (key, time) VALUES (NULL, '2024-01-01 00:00:00')")
            .await
            .is_err()
    );
    let schema = engine
        .columnar
        .schema("readings")
        .expect("columnar metadata")
        .expect("schema");
    assert_eq!(schema.columns.len(), 3);
    assert!(schema.columns[0].primary_key);
    assert_eq!(schema.columns[0].default, None);
}

#[tokio::test]
async fn declared_duplicate_keys_leave_the_batch_unchanged() {
    let engine = test_engine().await;
    engine.execute_sql("CREATE COLLECTION keyed (id TEXT PRIMARY KEY DEFAULT UUID_V7, value BIGINT) WITH storage = 'columnar'")
        .await.expect("create");
    assert!(
        engine
            .execute_sql("INSERT INTO keyed (id, value) VALUES (NULL, 1)")
            .await
            .is_err()
    );
    let error = engine
        .execute_sql("INSERT INTO keyed (id, value) VALUES ('a', 1), ('a', 2)")
        .await
        .expect_err("duplicate batch");
    assert!(matches!(
        error,
        crate::error::LiteError::UniqueViolation { .. }
    ));
    assert!(
        engine
            .columnar
            .list_rows("keyed")
            .await
            .expect("rows")
            .is_empty()
    );
    engine
        .execute_sql("INSERT INTO keyed (id, value) VALUES ('a', 1)")
        .await
        .expect("seed");
    let error = engine
        .execute_sql("INSERT INTO keyed (id, value) VALUES ('b', 2), ('a', 3)")
        .await
        .expect_err("stored duplicate");
    assert!(matches!(
        error,
        crate::error::LiteError::UniqueViolation { .. }
    ));
    let result = engine
        .execute_sql("SELECT id, value FROM keyed")
        .await
        .expect("rows");
    assert_eq!(
        result.rows,
        vec![vec![Value::String("a".into()), Value::Integer(1)]]
    );
    let result = engine
        .execute_sql(
            "INSERT INTO keyed (id, value) VALUES ('a', 9), ('b', 2) ON CONFLICT DO NOTHING",
        )
        .await
        .expect("skip duplicate");
    assert_eq!(result.rows_affected, 1);
}

#[tokio::test]
async fn composite_primary_keys_use_every_declared_column() {
    use nodedb_types::columnar::{ColumnDef, ColumnType, ColumnarProfile, ColumnarSchema};

    let engine = test_engine().await;
    let schema = ColumnarSchema::new(vec![
        ColumnDef::required("tenant", ColumnType::Int64).with_primary_key(),
        ColumnDef::required("id", ColumnType::Int64).with_primary_key(),
        ColumnDef::nullable("value", ColumnType::Int64),
    ])
    .expect("schema");
    engine
        .columnar
        .create_collection("composite", schema, ColumnarProfile::Plain, false)
        .await
        .expect("create");
    let result = engine
        .execute_sql("INSERT INTO composite (tenant, id, value) VALUES (1, 1, 10), (1, 2, 20)")
        .await
        .expect("distinct composite keys");
    assert_eq!(result.rows_affected, 2);
    let error = engine
        .execute_sql("INSERT INTO composite (tenant, id, value) VALUES (1, 3, 30), (1, 2, 99)")
        .await
        .expect_err("stored composite duplicate");
    assert!(matches!(
        error,
        crate::error::LiteError::UniqueViolation { .. }
    ));
    assert_eq!(
        engine
            .columnar
            .list_rows("composite")
            .await
            .expect("rows")
            .len(),
        2
    );
    let error = engine
        .execute_sql("INSERT INTO composite (tenant, id, value) VALUES (2, 1, 30), (2, 1, 99)")
        .await
        .expect_err("composite batch duplicate");
    assert!(matches!(
        error,
        crate::error::LiteError::UniqueViolation { .. }
    ));
    assert_eq!(
        engine
            .columnar
            .list_rows("composite")
            .await
            .expect("rows")
            .len(),
        2
    );
    let result = engine.execute_sql("INSERT INTO composite (tenant, id, value) VALUES (1, 2, 99), (1, 3, 30) ON CONFLICT DO NOTHING")
        .await.expect("skip complete duplicate");
    assert_eq!(result.rows_affected, 1);
    engine
        .columnar
        .insert(
            "composite",
            &[Value::Integer(1), Value::Integer(1), Value::Integer(90)],
            crate::runtime::next_system_ordinal(
                crate::engine::fts::ordinal_admission::OrdinalAdmission::for_tests(),
            ),
        )
        .await
        .expect("direct keyed overwrite");
    let rows = engine.columnar.list_rows("composite").await.expect("rows");
    assert_eq!(rows.len(), 3);
    assert!(rows.contains(&vec![
        Value::Integer(1),
        Value::Integer(1),
        Value::Integer(90)
    ]));
}

#[tokio::test]
async fn descriptor_without_declaration_provenance_refuses_insertion() {
    use crate::storage::engine::StorageEngine;

    let engine = test_engine().await;
    engine.execute_sql("CREATE COLLECTION legacy_keyed (id TEXT PRIMARY KEY, value BIGINT) WITH storage = 'columnar'")
        .await.expect("create");
    let key = b"collection:legacy_keyed";
    let bytes = engine
        .storage
        .get(nodedb_types::Namespace::Meta, key)
        .await
        .expect("metadata")
        .expect("present");
    let mut meta: crate::nodedb::collection::ddl::CollectionMeta =
        sonic_rs::from_slice(&bytes).expect("metadata");
    let mut descriptor: nodedb_types::sync::wire::CollectionDescriptor =
        sonic_rs::from_str(meta.descriptor_json.as_deref().expect("descriptor"))
            .expect("descriptor");
    descriptor.declared_primary_key = Vec::new();
    meta.descriptor_json = Some(sonic_rs::to_string(&descriptor).expect("descriptor"));
    engine
        .storage
        .put(
            nodedb_types::Namespace::Meta,
            key,
            &sonic_rs::to_vec(&meta).expect("metadata"),
        )
        .await
        .expect("persist metadata");
    engine
        .storage
        .delete(
            nodedb_types::Namespace::Meta,
            &crate::nodedb::collection::identity::declaration_marker_key("legacy_keyed"),
        )
        .await
        .expect("remove provenance");
    let error = engine
        .execute_sql("INSERT INTO legacy_keyed (id, value) VALUES ('a', 1)")
        .await
        .expect_err("ambiguous declaration");
    assert!(matches!(error, crate::error::LiteError::Unsupported { .. }));
    assert!(
        engine
            .columnar
            .list_rows("legacy_keyed")
            .await
            .expect("rows")
            .is_empty()
    );
}

#[tokio::test]
async fn physical_composite_duplicates_leave_the_batch_unchanged() {
    use crate::query::columnar_ops::writes::{InsertParams, insert};
    use nodedb_physical::physical_plan::columnar::ColumnarInsertIntent;
    use nodedb_types::columnar::{ColumnDef, ColumnType, ColumnarProfile, ColumnarSchema};

    let engine = test_engine().await;
    let schema = ColumnarSchema::new(vec![
        ColumnDef::required("tenant", ColumnType::Int64).with_primary_key(),
        ColumnDef::required("id", ColumnType::Int64).with_primary_key(),
        ColumnDef::required("value", ColumnType::String),
    ])
    .expect("schema");
    engine
        .columnar
        .create_collection("physical_keys", schema, ColumnarProfile::Plain, false)
        .await
        .expect("create");
    let payload = br#"[{"tenant":1,"id":1,"value":"a"},{"tenant":1,"id":2,"value":"b"},{"tenant":1,"id":1,"value":"c"}]"#;
    let params = |payload: &'static [u8], intent| InsertParams {
        payload,
        format: "json",
        intent,
        on_conflict_updates: &[],
        schema_bytes: &[],
        system_from: crate::engine::fts::ordinal_admission::SystemStamp::Fresh(
            crate::engine::fts::ordinal_admission::OrdinalAdmission::for_tests(),
        ),
        restored_versions: &[],
    };
    let guard = engine.fts_state.admit_mutation().await.expect("admit");
    let error = insert(
        &engine,
        guard.permit(),
        "physical_keys",
        params(payload, ColumnarInsertIntent::InsertUnique),
    )
    .await
    .expect_err("duplicate batch");
    assert!(matches!(
        error,
        crate::error::LiteError::UniqueViolation { .. }
    ));
    assert!(
        engine
            .columnar
            .list_rows("physical_keys")
            .await
            .expect("rows")
            .is_empty()
    );
    let (result, rows) = insert(
        &engine,
        guard.permit(),
        "physical_keys",
        params(payload, ColumnarInsertIntent::InsertIfAbsent),
    )
    .await
    .expect("skip duplicate");
    assert_eq!(result.rows_affected, 2);
    assert_eq!(rows.len(), 2);
    let invalid = br#"[{"tenant":2,"id":1,"value":"valid"},{"tenant":2,"id":2,"value":null}]"#;
    insert(
        &engine,
        guard.permit(),
        "physical_keys",
        params(invalid, ColumnarInsertIntent::InsertUnique),
    )
    .await
    .expect_err("late null in required non-key column");
    assert_eq!(
        engine
            .columnar
            .list_rows("physical_keys")
            .await
            .expect("rows")
            .len(),
        2
    );
}

#[tokio::test]
async fn physical_skip_preserves_payload_row_stamp() {
    use crate::query::columnar_ops::writes::{InsertParams, insert};
    use nodedb_columnar::VersionCut;
    use nodedb_physical::physical_plan::columnar::ColumnarInsertIntent;
    use nodedb_types::columnar::{ColumnDef, ColumnType, ColumnarProfile, ColumnarSchema};

    let engine = test_engine().await;
    let schema = ColumnarSchema::new(vec![
        ColumnDef::required("id", ColumnType::String).with_primary_key(),
    ])
    .expect("schema");
    engine
        .columnar
        .create_collection("stamped", schema, ColumnarProfile::Plain, true)
        .await
        .expect("create");
    engine
        .columnar
        .insert(
            "stamped",
            &[
                Value::Null,
                Value::Null,
                Value::Null,
                Value::String("a".into()),
            ],
            90,
        )
        .await
        .expect("seed");
    let guard = engine.fts_state.admit_mutation().await.expect("admit");
    let (result, written) = insert(
        &engine,
        guard.permit(),
        "stamped",
        InsertParams {
            payload: br#"[{"id":"a"},{"id":"b"}]"#,
            format: "json",
            intent: ColumnarInsertIntent::InsertIfAbsent,
            on_conflict_updates: &[],
            schema_bytes: &[],
            system_from: crate::engine::fts::ordinal_admission::SystemStamp::At(100),
            restored_versions: &[],
        },
    )
    .await
    .expect("insert");
    // A stored row leads with its audit cells: the stamp, then all valid time.
    let stored = |stamp: i64, id: &str| {
        vec![
            Value::Integer(stamp),
            Value::Integer(i64::MIN),
            Value::Integer(i64::MAX),
            Value::String(id.into()),
        ]
    };
    assert_eq!(result.rows_affected, 1);
    assert_eq!(written, vec![stored(101, "b")]);
    let at_100 = engine
        .columnar
        .scan_versions("stamped", VersionCut::At(100))
        .await
        .expect("at 100");
    assert_eq!(at_100.len(), 1);
    assert_eq!(at_100[0].values, stored(90, "a"));
    let at_101 = engine
        .columnar
        .scan_versions("stamped", VersionCut::At(101))
        .await
        .expect("at 101");
    let b = at_101
        .iter()
        .find(|row| row.values == stored(101, "b"))
        .expect("second payload row");
    assert_eq!(b.sys_from, 101);
}

#[tokio::test]
async fn a_composite_key_persists_every_key_column_in_schema_order() {
    let engine = test_engine().await;
    engine
        .execute_sql(
            "CREATE COLLECTION readings (region TEXT PRIMARY KEY, x BIGINT, id BIGINT PRIMARY KEY) \
             WITH (engine='columnar')",
        )
        .await
        .expect("create");
    let descriptor =
        crate::nodedb::collection::identity::load_descriptor(engine.storage.as_ref(), "readings")
            .await
            .expect("metadata")
            .expect("descriptor");
    assert_eq!(descriptor.declared_primary_key, vec!["region", "id"]);
}
