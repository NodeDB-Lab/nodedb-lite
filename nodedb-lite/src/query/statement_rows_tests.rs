//! Materialized relation scope, schema, row-shape, and lifetime coverage.

use nodedb_types::Value;

use super::engine::test_engine;

#[tokio::test]
async fn dependent_definitions_filter_sort_and_reuse_public_rows() {
    let engine = test_engine().await;
    for sql in [
        "CREATE COLLECTION numbers (id BIGINT PRIMARY KEY, value BIGINT) WITH storage = 'columnar'",
        "INSERT INTO numbers (id, value) VALUES (1, 10), (2, 20), (3, 30)",
    ] {
        engine.execute_sql(sql).await.expect("seed");
    }
    let result = engine.execute_sql("WITH first_rows AS (SELECT value AS n FROM numbers), second_rows AS (SELECT n + 1 AS n FROM first_rows) SELECT n FROM second_rows WHERE n > 11 ORDER BY n DESC LIMIT 1")
        .await.expect("dependent definitions");
    assert_eq!(result.columns, ["n"]);
    assert_eq!(result.rows, vec![vec![Value::Integer(31)]]);
    let reused = engine.execute_sql("WITH c AS (SELECT id, value FROM numbers) SELECT l.value, r.value FROM c l JOIN c r ON l.id = r.id")
        .await.expect("reused binding");
    assert_eq!(reused.rows.len(), 3);
    assert!(reused.rows.iter().all(|row| row[0] == row[1]));
    let empty = engine
        .execute_sql("WITH c AS (SELECT id, value FROM numbers WHERE value < 0) SELECT * FROM c")
        .await
        .expect("empty binding");
    assert_eq!(empty.columns, ["id", "value"]);
    assert!(empty.rows.is_empty());
}

#[tokio::test]
async fn nested_bindings_shadow_only_their_lexical_scope() {
    let engine = test_engine().await;
    let result = engine.execute_sql("WITH c AS (SELECT 1 AS n) SELECT a.n, b.n FROM c a CROSS JOIN (WITH c AS (SELECT 2 AS n) SELECT n FROM c) b")
        .await.expect("nested scopes");
    assert_eq!(
        result.rows,
        vec![vec![Value::Integer(1), Value::Integer(2)]]
    );
    let derived = engine
        .execute_sql("SELECT d.n FROM (SELECT 7 AS n) d")
        .await
        .expect("derived binding");
    assert_eq!(derived.rows, vec![vec![Value::Integer(7)]]);
    for sql in [
        "CREATE COLLECTION orders (id BIGINT PRIMARY KEY, amount BIGINT) WITH storage = 'columnar'",
        "CREATE COLLECTION customers (id BIGINT PRIMARY KEY) WITH storage = 'columnar'",
        "INSERT INTO orders (id, amount) VALUES (1, 42), (2, 75)",
        "INSERT INTO customers (id) VALUES (1), (2)",
    ] {
        engine.execute_sql(sql).await.expect("join seed");
    }
    let joined = engine.execute_sql("WITH picked AS (SELECT o.amount FROM orders o JOIN customers c ON o.id = c.id) SELECT amount FROM picked ORDER BY amount")
        .await.expect("qualified JOIN body projection");
    assert_eq!(joined.columns, ["amount"]);
    assert_eq!(
        joined.rows,
        vec![vec![Value::Integer(42)], vec![Value::Integer(75)]]
    );
}

#[tokio::test]
async fn scoped_typed_document_and_data_fields_stay_literal() {
    let engine = test_engine().await;
    engine.execute_sql("CREATE COLLECTION typed_rows (id BIGINT PRIMARY KEY, document TEXT, data BYTES) WITH storage = 'columnar'")
        .await.expect("create");
    let document = Value::String("{\"hidden\":999}".into());
    let data = Value::Bytes(
        zerompk::to_msgpack_vec(&Value::Object(std::collections::HashMap::from([(
            "hidden".into(),
            Value::Integer(999),
        )])))
        .expect("MessagePack"),
    );
    engine
        .columnar
        .insert(
            "typed_rows",
            &[Value::Integer(1), document.clone(), data.clone()],
            crate::runtime::next_system_ordinal(
                crate::engine::fts::ordinal_admission::OrdinalAdmission::for_tests(),
            ),
        )
        .await
        .expect("seed");
    let result = engine.execute_sql("WITH c AS (SELECT * FROM typed_rows) SELECT document, data FROM c WHERE document = '{\"hidden\":999}'")
        .await.expect("literal scoped fields");
    assert_eq!(result.columns, ["document", "data"]);
    assert_eq!(result.rows, vec![vec![document, data]]);
    let computed = engine.execute_sql("WITH c AS (SELECT document || '' AS copied, data FROM typed_rows WHERE document = '{\"hidden\":999}' ORDER BY LENGTH(document)) SELECT copied, data FROM c")
        .await.expect("typed body expressions");
    assert_eq!(computed.columns, ["copied", "data"]);
    assert_eq!(computed.rows, result.rows);
}

#[tokio::test]
async fn indexed_document_definition_materializes_public_payload_fields() {
    use nodedb_sql::types::SqlPlan;
    use std::sync::Arc;
    let engine = test_engine().await;
    for sql in [
        "CREATE COLLECTION indexed_docs",
        "INSERT INTO indexed_docs (id, category, label) VALUES ('a', 'match', 'chosen'), ('b', 'other', 'excluded')",
        "CREATE INDEX category_index ON indexed_docs(category)",
    ] {
        engine.execute_sql(sql).await.expect("seed");
    }
    let catalog = super::catalog::LiteCatalog::new(
        Arc::clone(&engine.crdt),
        Arc::clone(&engine.strict),
        Arc::clone(&engine.columnar),
        Default::default(),
    )
    .with_indexes(Arc::clone(&engine.indexes));
    let plans = nodedb_sql::plan_sql(
        "WITH c AS (SELECT * FROM indexed_docs WHERE category = 'match') SELECT label FROM c",
        &catalog,
    )
    .expect("indexed CTE plan");
    let SqlPlan::Cte(cte) = &plans[0] else {
        panic!("expected CTE plan")
    };
    assert!(matches!(
        cte.definitions[0].1,
        SqlPlan::DocumentIndexLookup(_)
    ));
    let result = engine
        .execute_plan(&plans[0])
        .await
        .expect("indexed definition");
    assert_eq!(result.columns, ["label"]);
    assert_eq!(result.rows, vec![vec![Value::String("chosen".into())]]);
    for projection in [
        Vec::new(),
        vec![nodedb_sql::types::Projection::Column("label".into())],
    ] {
        let range = SqlPlan::RangeScan(nodedb_sql::types::RangeScanPlan {
            collection: "indexed_docs".into(),
            alias: None,
            engine: nodedb_sql::types::EngineType::DocumentSchemaless,
            field: "id".into(),
            lower: None,
            lower_inclusive: true,
            upper: None,
            upper_inclusive: false,
            ascending: true,
            filters: Vec::new(),
            sort_keys: Vec::new(),
            limit: Some(10),
            offset: 0,
            case_insensitive: false,
            temporal: nodedb_sql::temporal::TemporalScope::default(),
            projection,
        });
        let result = engine
            .execute_rows(&range, super::statement_rows::ExecutionContext::default())
            .await
            .expect("range source")
            .relational()
            .expect("public row decoding");
        let label = result
            .columns
            .iter()
            .position(|column| column == "label")
            .expect("public range field");
        let labels = result
            .rows
            .iter()
            .map(|row| match &row[label] {
                Value::String(label) => label.clone(),
                other => panic!("unexpected label {other:?}"),
            })
            .collect::<std::collections::BTreeSet<_>>();
        assert_eq!(
            labels,
            std::collections::BTreeSet::from(["chosen".into(), "excluded".into()])
        );
    }
}

#[tokio::test]
async fn positional_alias_lists_refuse_without_renaming_body_outputs() {
    let engine = test_engine().await;
    for sql in [
        "WITH c(x) AS (SELECT 1 AS n) SELECT x FROM c",
        "WITH c(x, y) AS (SELECT 1 AS n) SELECT * FROM c",
        "SELECT x FROM (SELECT 1 AS n) AS d(x)",
        "WITH c AS (SELECT 1 AS n) SELECT x FROM (SELECT n FROM c) AS d(x)",
    ] {
        let error = engine
            .execute_sql(sql)
            .await
            .expect_err("unsupported positional aliases");
        assert!(matches!(error, crate::error::LiteError::Unsupported { .. }));
    }
    let result = engine
        .execute_sql("WITH c AS (SELECT 1 AS chosen) SELECT chosen FROM c")
        .await
        .expect("body output alias");
    assert_eq!(result.columns, ["chosen"]);
    assert_eq!(result.rows, vec![vec![Value::Integer(1)]]);
    let duplicate = engine
        .execute_sql("WITH c AS (SELECT 1 AS chosen, 2 AS chosen) SELECT * FROM c")
        .await
        .expect("duplicate output labels");
    assert_eq!(duplicate.columns, ["chosen", "chosen"]);
    assert_eq!(
        duplicate.rows,
        vec![vec![Value::Integer(1), Value::Integer(2)]]
    );
}

#[tokio::test]
async fn mixed_star_materializes_payload_fields_for_scan_index_and_point_get() {
    use nodedb_sql::types::{EngineType, Projection, SqlExpr, SqlPlan, SqlValue};
    use std::sync::Arc;
    let engine = test_engine().await;
    for sql in [
        "CREATE COLLECTION docs",
        "INSERT INTO docs (id, category, payload_field) VALUES ('a', 'match', 'retained')",
        "CREATE INDEX category_index ON docs(category)",
    ] {
        engine.execute_sql(sql).await.expect("seed");
    }
    let catalog = super::catalog::LiteCatalog::new(
        Arc::clone(&engine.crdt),
        Arc::clone(&engine.strict),
        Arc::clone(&engine.columnar),
        Default::default(),
    )
    .with_indexes(Arc::clone(&engine.indexes));
    fn source_leaf(plan: &SqlPlan) -> &SqlPlan {
        match plan {
            SqlPlan::Subquery { input, .. } => source_leaf(input),
            _ => plan,
        }
    }
    for (predicate, route) in [
        ("", "Scan"),
        ("WHERE category = 'match'", "DocumentIndexLookup"),
        ("WHERE id = 'a'", "Scan"),
    ] {
        let sql = format!(
            "WITH c AS (SELECT *, 1 AS extra FROM docs {predicate}) SELECT payload_field, extra FROM c"
        );
        let plans = nodedb_sql::plan_sql(&sql, &catalog).expect("mixed wildcard plan");
        let SqlPlan::Cte(cte) = &plans[0] else {
            panic!("expected CTE")
        };
        assert_eq!(source_leaf(&cte.definitions[0].1).variant_name(), route);
        let result = engine
            .execute_plan(&plans[0])
            .await
            .expect("mixed wildcard source");
        assert_eq!(result.columns, ["payload_field", "extra"]);
        assert_eq!(
            result.rows,
            vec![vec![Value::String("retained".into()), Value::Integer(1)]]
        );
    }
    let point_get = SqlPlan::PointGet {
        collection: "docs".into(),
        alias: None,
        engine: EngineType::DocumentSchemaless,
        key_column: "id".into(),
        key_value: SqlValue::String("a".into()),
        projection: vec![
            Projection::Star,
            Projection::Computed {
                expr: SqlExpr::Literal(SqlValue::Int(1)),
                alias: "extra".into(),
            },
        ],
    };
    let result = engine
        .execute_plan(&point_get)
        .await
        .expect("genuine mixed-star point get");
    assert_eq!(result.rows.len(), 1);
    let payload = result
        .columns
        .iter()
        .position(|column| column == "payload_field")
        .expect("public payload");
    let extra = result
        .columns
        .iter()
        .position(|column| column == "extra")
        .expect("computed extra");
    assert_eq!(result.rows[0][payload], Value::String("retained".into()));
    assert_eq!(result.rows[0][extra], Value::Integer(1));
    let pure_star = engine
        .execute_sql("SELECT * FROM docs")
        .await
        .expect("ordinary star");
    assert_eq!(pure_star.columns, ["id", "document"]);
    assert!(matches!(pure_star.rows[0][1], Value::Bytes(_)));
}

#[tokio::test]
async fn body_alias_swaps_read_original_source_columns() {
    let engine = test_engine().await;
    for sql in [
        "CREATE COLLECTION aliases (id BIGINT PRIMARY KEY, a BIGINT, b BIGINT) WITH storage = 'columnar'",
        "INSERT INTO aliases (id, a, b) VALUES (1, 10, 20)",
    ] {
        engine.execute_sql(sql).await.expect("seed");
    }
    let result = engine
        .execute_sql("WITH c AS (SELECT a AS b, b AS a FROM aliases) SELECT a, b FROM c")
        .await
        .expect("body aliases swap source names");
    assert_eq!(result.columns, ["a", "b"]);
    assert_eq!(
        result.rows,
        vec![vec![Value::Integer(20), Value::Integer(10)]]
    );
}

#[tokio::test]
async fn concurrent_and_errored_statements_do_not_share_bindings() {
    let engine = test_engine().await;
    let (left, right) = tokio::join!(
        engine.execute_sql("WITH c AS (SELECT 1 AS n) SELECT n FROM c"),
        engine.execute_sql("WITH c AS (SELECT 2 AS n) SELECT n FROM c"),
    );
    assert_eq!(left.expect("left").rows, vec![vec![Value::Integer(1)]]);
    assert_eq!(right.expect("right").rows, vec![vec![Value::Integer(2)]]);
    for sql in [
        "CREATE COLLECTION c (id BIGINT PRIMARY KEY, value BIGINT) WITH storage = 'columnar'",
        "INSERT INTO c (id, value) VALUES (1, 99)",
        "CREATE COLLECTION zero_rows (id BIGINT PRIMARY KEY, value BIGINT) WITH storage = 'columnar'",
        "INSERT INTO zero_rows (id, value) VALUES (1, 0)",
    ] {
        engine.execute_sql(sql).await.expect("seed");
    }
    engine.execute_sql("WITH c AS (SELECT value FROM zero_rows), broken AS (SELECT 1 / value AS n FROM c) SELECT * FROM broken")
        .await.expect_err("runtime definition error");
    let result = engine
        .execute_sql("SELECT value FROM c")
        .await
        .expect("stored namesake");
    assert_eq!(result.rows, vec![vec![Value::Integer(99)]]);
}

#[tokio::test]
async fn scoped_index_leaf_refuses_before_reading_a_stored_namesake() {
    use super::statement_rows::{ExecutionContext, StatementRows};
    use nodedb_sql::types::SqlPlan;
    use nodedb_types::result::QueryResult;
    let engine = test_engine().await;
    let context = ExecutionContext {
        rows: StatementRows::default().bind(
            "source".into(),
            QueryResult {
                columns: vec!["id".into()],
                rows: Vec::new(),
                rows_affected: 0,
                command: None,
            },
        ),
        ..ExecutionContext::default()
    };
    let plan = SqlPlan::MultiVectorSearch {
        collection: "source".into(),
        query_vector: vec![1.0],
        top_k: 1,
        ef_search: 1,
        projection: Vec::new(),
        temporal: nodedb_sql::temporal::TemporalScope::default(),
    };
    let error = engine
        .execute_rows(&plan, context)
        .await
        .err()
        .expect("unsupported scoped leaf");
    assert!(matches!(error, crate::error::LiteError::Unsupported { .. }));
}

#[tokio::test]
async fn scoped_point_get_retains_duplicate_matches_and_applies_projection() {
    use super::statement_rows::{ExecutionContext, StatementRows};
    use nodedb_sql::types::{EngineType, Projection, SqlPlan, SqlValue};
    use nodedb_types::result::QueryResult;
    let engine = test_engine().await;
    let context = ExecutionContext {
        rows: StatementRows::default().bind(
            "c".into(),
            QueryResult {
                columns: vec!["id".into(), "value".into()],
                rows: vec![
                    vec![Value::Integer(1), Value::Integer(10)],
                    vec![Value::Integer(1), Value::Integer(20)],
                ],
                rows_affected: 0,
                command: None,
            },
        ),
        ..ExecutionContext::default()
    };
    let plan = SqlPlan::PointGet {
        collection: "c".into(),
        alias: None,
        engine: EngineType::DocumentSchemaless,
        key_column: "id".into(),
        key_value: SqlValue::Int(1),
        projection: vec![Projection::Column("value".into())],
    };
    let result = engine
        .execute_rows(&plan, context)
        .await
        .expect("scoped point get")
        .result;
    assert_eq!(result.columns, ["value"]);
    assert_eq!(
        result.rows,
        vec![vec![Value::Integer(10)], vec![Value::Integer(20)]]
    );
}

#[tokio::test]
async fn scoped_temporal_scan_refuses_without_reading_storage() {
    use super::statement_rows::{ExecutionContext, StatementRows};
    use nodedb_sql::types::{EngineType, SqlPlan};
    use nodedb_types::result::QueryResult;
    let engine = test_engine().await;
    let context = ExecutionContext {
        rows: StatementRows::default().bind(
            "c".into(),
            QueryResult {
                columns: vec!["id".into()],
                rows: Vec::new(),
                rows_affected: 0,
                command: None,
            },
        ),
        ..ExecutionContext::default()
    };
    let plan = SqlPlan::Scan {
        collection: "c".into(),
        alias: None,
        engine: EngineType::DocumentSchemaless,
        filters: Vec::new(),
        projection: Vec::new(),
        sort_keys: Vec::new(),
        limit: None,
        offset: 0,
        distinct: false,
        window_functions: Vec::new(),
        temporal: nodedb_sql::temporal::TemporalScope {
            system_time: nodedb_types::SystemTimeScope::AsOf(1),
            ..Default::default()
        },
    };
    let error = engine
        .execute_rows(&plan, context)
        .await
        .err()
        .expect("unsupported temporal read");
    assert!(matches!(error, crate::error::LiteError::Unsupported { .. }));
}

#[tokio::test]
async fn set_aggregate_and_insert_sources_keep_their_statement_scope() {
    let engine = test_engine().await;
    for sql in [
        "CREATE COLLECTION inputs (id BIGINT PRIMARY KEY, value BIGINT) WITH storage = 'columnar'",
        "INSERT INTO inputs (id, value) VALUES (1, 10), (2, 20)",
        "CREATE COLLECTION outputs (id BIGINT PRIMARY KEY, value BIGINT) WITH storage = 'strict'",
    ] {
        engine.execute_sql(sql).await.expect("seed");
    }
    let set = engine
        .execute_sql(
            "WITH c AS (SELECT id FROM inputs) SELECT id FROM c UNION ALL SELECT id FROM c",
        )
        .await
        .expect("scoped union");
    assert_eq!(set.rows.len(), 4);
    let aggregate = engine
        .execute_sql("WITH c AS (SELECT id FROM inputs) SELECT COUNT(*) AS count FROM c")
        .await
        .expect("scoped aggregate");
    assert_eq!(aggregate.rows, vec![vec![Value::Integer(2)]]);
    let inserted = engine.execute_sql("INSERT INTO outputs (id, value) WITH c AS (SELECT id, value FROM inputs) SELECT id, value FROM c")
        .await.expect("scoped INSERT source");
    assert_eq!(inserted.rows_affected, 2);
    let result = engine
        .execute_sql("SELECT id, value FROM outputs ORDER BY id")
        .await
        .expect("inserted rows");
    assert_eq!(
        result.rows,
        vec![
            vec![Value::Integer(1), Value::Integer(10)],
            vec![Value::Integer(2), Value::Integer(20)]
        ]
    );
}
