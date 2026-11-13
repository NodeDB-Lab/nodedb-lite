//! Public timeseries fields remain independent of private storage keys.

use nodedb_types::Value;

use crate::query::engine::test_engine;

#[tokio::test]
async fn self_contained_cte_plan_keeps_its_outer_result() {
    use nodedb_sql::types::{CtePlan, SqlPlan, SqlValue};

    let engine = test_engine().await;
    let plan = SqlPlan::Cte(CtePlan {
        definitions: Vec::new(),
        outer: Box::new(SqlPlan::ConstantResult {
            columns: vec!["answer".into()],
            values: vec![SqlValue::Int(42)],
            cast_types: vec![None],
            volatile: false,
        }),
    });
    let result = engine
        .execute_plan(&plan)
        .await
        .expect("self-contained CTE");
    assert_eq!(result.columns, ["answer"]);
    assert_eq!(result.rows, vec![vec![Value::Integer(42)]]);
}

#[tokio::test]
async fn timeseries_user_identity_fields_preserve_repeated_values_and_name_collisions() {
    // Only the native build installs an outbound queue, so only it needs the
    // engine mutable.
    #[cfg(target_arch = "wasm32")]
    let engine = test_engine().await;
    #[cfg(not(target_arch = "wasm32"))]
    let (engine, outbound) = {
        let mut engine = test_engine().await;
        let outbound = std::sync::Arc::new(
            crate::sync::TimeseriesOutbound::open(std::sync::Arc::clone(&engine.storage))
                .await
                .expect("queue"),
        );
        std::sync::Arc::get_mut(&mut engine.columnar)
            .expect("exclusive engine")
            .set_timeseries_outbound(std::sync::Arc::clone(&outbound));
        (engine, outbound)
    };
    engine.execute_sql("CREATE TIMESERIES COLLECTION samples (time TIMESTAMP NOT NULL, id TEXT, _rowid TEXT, _rowid_1 TEXT, value BIGINT)")
        .await.expect("create");
    engine.execute_sql("INSERT INTO samples (time, id, _rowid, _rowid_1, value) VALUES ('2024-01-01 00:00:00', 'same', 'user', 'other', 1), ('2024-01-01 00:00:00', 'same', 'user', 'other', 2), ('2024-01-01 00:00:00', 'same', 'user', 'other', 3)")
        .await.expect("insert");
    let schema = engine
        .columnar
        .schema("samples")
        .expect("columnar metadata")
        .expect("schema");
    assert_eq!(schema.columns[0].name, "_rowid_2");
    assert!(schema.columns[0].primary_key);
    assert!(
        !schema
            .columns
            .iter()
            .find(|column| column.name == "id")
            .expect("public id")
            .primary_key
    );
    let result = engine
        .execute_sql("SELECT * FROM samples ORDER BY value")
        .await
        .expect("rows");
    assert_eq!(
        result.columns,
        ["time", "id", "_rowid", "_rowid_1", "value"]
    );
    assert_eq!(result.rows.len(), 3);
    for row in &result.rows {
        assert_eq!(row[1], Value::String("same".into()));
        assert_eq!(row[2], Value::String("user".into()));
        assert_eq!(row[3], Value::String("other".into()));
    }
    #[cfg(not(target_arch = "wasm32"))]
    {
        let queued = outbound.drain_batch(3).await.expect("queued rows");
        assert_eq!(queued.len(), 3);
        for (_, batch) in &queued {
            assert_eq!(batch.column_names, result.columns);
        }
        let rows = queued
            .into_iter()
            .flat_map(|(_, batch)| batch.rows)
            .collect::<Vec<_>>();
        assert_eq!(rows, result.rows);
    }
    engine
        .execute_sql("CREATE COLLECTION source")
        .await
        .expect("stored source");
    engine
        .execute_sql("INSERT INTO source (id, value) VALUES ('stored', 99)")
        .await
        .expect("stored source row");
    let cte = engine
        .execute_sql("WITH source AS (SELECT * FROM samples) SELECT * FROM source WHERE id = 'same' ORDER BY value")
        .await.expect("CTE public rows shadow stored source");
    assert_eq!(cte.columns, result.columns);
    assert_eq!(cte.rows, result.rows);
    let joined = engine
        .execute_sql("SELECT * FROM samples s JOIN samples t ON s.value = t.value")
        .await
        .expect("joined rows");
    assert!(
        !joined
            .columns
            .iter()
            .any(|column| column.contains("_rowid_2"))
    );
    assert_eq!(joined.rows.len(), 3);
    let projected = engine
        .execute_sql("SELECT s.value, t.value FROM samples s JOIN samples t ON s.value = t.value")
        .await
        .expect("qualified self-join projection");
    assert_eq!(projected.columns, ["s.value", "t.value"]);
    assert_eq!(projected.rows.len(), 3);
    let mut values = std::collections::HashSet::new();
    for row in projected.rows {
        assert_eq!(row[0], row[1]);
        let Value::Integer(value) = row[0] else {
            panic!("expected joined metric value")
        };
        values.insert(value);
    }
    assert_eq!(values, std::collections::HashSet::from([1, 2, 3]));
}

#[tokio::test]
async fn computed_alias_uses_public_values_when_named_like_private_storage_identity() {
    use crate::query::columnar_ops::reads::{ScanParams, scan};
    use nodedb_columnar::VersionCut;
    use nodedb_query::ComputedColumn;
    use nodedb_query::expr::{BinaryOp, SqlExpr};

    let engine = test_engine().await;
    engine
        .execute_sql("CREATE TIMESERIES COLLECTION metrics (time TIMESTAMP NOT NULL, value BIGINT)")
        .await
        .expect("create");
    engine.execute_sql("INSERT INTO metrics (time, value) VALUES ('2024-01-01 00:00:00', 10), ('2024-01-01 00:00:00', 20)")
        .await.expect("insert");
    let computed = vec![
        ComputedColumn {
            alias: "_rowid".into(),
            expr: SqlExpr::BinaryOp {
                left: Box::new(SqlExpr::Column("value".into())),
                op: BinaryOp::Add,
                right: Box::new(SqlExpr::Literal(Value::Integer(1))),
            },
        },
        ComputedColumn {
            alias: "body".into(),
            expr: SqlExpr::Column("*".into()),
        },
    ];
    let result = scan(
        &engine,
        "metrics",
        ScanParams {
            projection: vec!["_rowid".into(), "body".into()],
            limit: 0,
            filters_bytes: Vec::new(),
            sort_keys: Vec::new(),
            cut: VersionCut::Current,
            valid_at_ms: None,
            prefilter: None,
            computed_columns: zerompk::to_msgpack_vec(&computed).expect("computed expressions"),
        },
    )
    .await
    .expect("physical computed aliases");
    assert_eq!(result.columns, ["_rowid", "body"]);
    assert_eq!(result.rows[0][0], Value::Integer(11));
    assert_eq!(result.rows[1][0], Value::Integer(21));
    for row in result.rows {
        let Value::Object(body) = &row[1] else {
            panic!("expected public row object")
        };
        assert_eq!(body.len(), 2);
        assert!(!body.contains_key("_rowid"));
    }
    let result = engine
        .execute_sql("SELECT value + 1 AS _rowid FROM metrics ORDER BY value")
        .await
        .expect("SQL computed alias");
    assert_eq!(result.columns, ["_rowid"]);
    assert_eq!(
        result.rows,
        vec![vec![Value::Integer(11)], vec![Value::Integer(21)]]
    );
}
