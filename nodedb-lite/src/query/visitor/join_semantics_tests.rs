// SPDX-License-Identifier: Apache-2.0

use nodedb_types::Value;

async fn typed_engine() -> crate::query::engine::LiteQueryEngine<crate::PagedbStorageMem> {
    let engine = crate::query::engine::test_engine().await;
    for sql in [
        "CREATE COLLECTION left_rows (id BIGINT, value BIGINT) WITH storage = 'columnar'",
        "CREATE COLLECTION right_rows (id BIGINT, value BIGINT) WITH storage = 'columnar'",
        "INSERT INTO left_rows (id, value) VALUES (1, 10), (2, 20)",
        "INSERT INTO right_rows (id, value) VALUES (1, 5), (2, 30)",
    ] {
        engine.execute_sql(sql).await.expect("seed");
    }
    engine
}

#[tokio::test]
async fn qualified_on_and_where_expressions_bind_both_inputs() {
    let engine = typed_engine().await;
    let result = engine.execute_sql("SELECT l.id, r.value FROM left_rows l JOIN right_rows r ON l.id = r.id AND l.value < r.value").await.expect("residual join");
    assert_eq!(result.rows, [vec![Value::Integer(2), Value::Integer(30)]]);
    let result = engine.execute_sql("SELECT l.id, r.value FROM left_rows l JOIN right_rows r ON l.id = r.id WHERE l.value + r.value > 20 LIMIT 1").await.expect("filtered join");
    assert_eq!(result.rows, [vec![Value::Integer(2), Value::Integer(30)]]);
}

#[tokio::test]
async fn residual_only_and_cross_join_preserve_qualifiers() {
    let engine = typed_engine().await;
    for sql in [
        "SELECT l.id, r.id FROM left_rows l JOIN right_rows r ON l.value < r.value",
        "SELECT l.id, r.id FROM left_rows l CROSS JOIN right_rows r WHERE l.value < r.value",
    ] {
        let mut rows = engine.execute_sql(sql).await.expect("non-equi join").rows;
        rows.sort_by_key(|row| format!("{row:?}"));
        assert_eq!(
            rows,
            [
                vec![Value::Integer(1), Value::Integer(2)],
                vec![Value::Integer(2), Value::Integer(2)]
            ]
        );
    }
}

#[tokio::test]
async fn self_join_and_cte_residuals_use_scoped_rows() {
    let engine = typed_engine().await;
    let result = engine.execute_sql("SELECT l.id, r.id FROM left_rows l JOIN left_rows r ON l.id = r.id AND l.value + r.value > 30").await.expect("self join");
    assert_eq!(result.rows, [vec![Value::Integer(2), Value::Integer(2)]]);
    let result = engine.execute_sql("WITH selected AS (SELECT id, value FROM left_rows WHERE id = 2) SELECT l.id, r.id FROM selected l JOIN right_rows r ON l.id = r.id AND l.value < r.value").await.expect("CTE join");
    assert_eq!(result.rows, [vec![Value::Integer(2), Value::Integer(2)]]);
}

#[tokio::test]
async fn ambiguous_bare_predicate_columns_return_errors() {
    let engine = typed_engine().await;
    assert!(
        engine
            .execute_sql(
                "SELECT l.id FROM left_rows l JOIN right_rows r ON l.id = r.id AND value > 0"
            )
            .await
            .is_err()
    );
    assert!(
        engine
            .execute_sql(
                "SELECT l.id FROM left_rows l JOIN right_rows r ON l.id = r.id WHERE value + 1 > 0"
            )
            .await
            .is_err()
    );
}

#[tokio::test]
async fn outer_join_rejected_candidates_and_empty_typed_columns_remain_visible() {
    let engine = typed_engine().await;
    for (kind, count) in [("LEFT", 2), ("RIGHT", 2), ("FULL", 4)] {
        let result = engine.execute_sql(&format!("SELECT l.id, r.id FROM left_rows l {kind} JOIN right_rows r ON l.id = r.id AND l.value > 100")).await.expect("outer residual");
        assert_eq!(result.columns, ["l.id", "r.id"]);
        assert_eq!(result.rows.len(), count);
        assert!(
            result
                .rows
                .iter()
                .all(|row| row.iter().any(|value| matches!(value, Value::Null)))
        );
    }
    engine
        .execute_sql(
            "CREATE COLLECTION empty_rows (id BIGINT, value BIGINT) WITH storage = 'columnar'",
        )
        .await
        .expect("empty collection");
    let result = engine
        .execute_sql("SELECT * FROM left_rows l LEFT JOIN empty_rows e ON l.id = e.id")
        .await
        .expect("empty outer side");
    assert_eq!(result.columns, ["l.id", "l.value", "e.id", "e.value"]);
    let result = engine
        .execute_sql("SELECT r.value, l.id FROM left_rows l JOIN right_rows r USING (id) LIMIT 0")
        .await
        .expect("zero limit");
    assert_eq!(result.columns, ["r.value", "l.id"]);
    assert!(result.rows.is_empty());
}

#[tokio::test]
async fn missing_dynamic_keys_do_not_form_matches() {
    let engine = crate::query::engine::test_engine().await;
    for sql in [
        "CREATE COLLECTION left_docs",
        "CREATE COLLECTION right_docs",
        "INSERT INTO left_docs (id, value) VALUES ('left', 1)",
        "INSERT INTO right_docs (id, value) VALUES ('right', 2)",
    ] {
        engine.execute_sql(sql).await.expect("seed");
    }
    let result = engine
        .execute_sql(
            "SELECT l.id, r.id FROM left_docs l JOIN right_docs r ON l.missing = r.missing",
        )
        .await
        .expect("missing keys");
    assert!(result.rows.is_empty());
    let result = engine.execute_sql("SELECT l.id, r.id FROM left_docs l LEFT JOIN right_docs r ON l.value = r.value AND l.missing > 0").await.expect("missing residual");
    assert_eq!(
        result.rows,
        [vec![Value::String("left".into()), Value::Null]]
    );
    assert!(
        engine
            .execute_sql("SELECT l.id FROM left_docs l JOIN right_docs r ON wrong.value = r.value")
            .await
            .is_err()
    );
}

#[tokio::test]
async fn excluded_alias_reads_join_columns() {
    let engine = typed_engine().await;
    let result = engine.execute_sql("SELECT \"excluded\".id, r.id FROM left_rows \"excluded\" JOIN right_rows r ON \"excluded\".id = r.id AND \"excluded\".value < r.value").await.expect("qualified alias");
    assert_eq!(result.rows, [vec![Value::Integer(2), Value::Integer(2)]]);
}

#[tokio::test]
async fn duplicate_projection_labels_preserve_each_source_value() {
    let engine = typed_engine().await;
    let result = engine.execute_sql("SELECT l.value AS same, r.value AS same FROM left_rows l JOIN right_rows r ON l.id = r.id WHERE l.id = 1").await.expect("duplicate labels");
    assert_eq!(result.columns, ["same", "same"]);
    assert_eq!(result.rows, [vec![Value::Integer(10), Value::Integer(5)]]);
}

/// A side that reads a named collection through a range read takes its
/// declared order from the catalog, as a scan side does.
#[tokio::test]
async fn a_range_scan_side_lists_its_declared_order() {
    let engine = crate::query::engine::test_engine().await;
    for sql in [
        "CREATE COLLECTION items (id TEXT NOT NULL PRIMARY KEY, zeta BIGINT, alpha TEXT) \
         WITH storage = 'strict'",
        "CREATE COLLECTION tags (tid TEXT NOT NULL PRIMARY KEY, weight BIGINT, item_id TEXT) \
         WITH storage = 'strict'",
        "INSERT INTO items (id, zeta, alpha) VALUES ('i1', 1, 'x'), ('i2', 2, 'y')",
        "INSERT INTO tags (tid, weight, item_id) VALUES ('t1', 5, 'i1'), ('t2', 9, 'i2')",
    ] {
        engine.execute_sql(sql).await.expect("seed");
    }
    let (mut plans, _) = engine
        .plan_statement("SELECT * FROM items i JOIN tags t ON i.id = t.item_id", &[])
        .await
        .expect("join plan");
    let nodedb_sql::types::SqlPlan::Join { right, on, .. } = &mut plans[0] else {
        panic!("expected a join, got {:?}", plans[0]);
    };
    // A range read carries no alias, so its rows key each field by the
    // collection name.
    **right = nodedb_sql::types::SqlPlan::RangeScan(nodedb_sql::types::RangeScanPlan {
        collection: "tags".into(),
        alias: None,
        engine: nodedb_sql::types::EngineType::DocumentSchemaless,
        field: "tid".into(),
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
        projection: Vec::new(),
    });
    *on = vec![("i.id".into(), "tags.item_id".into())];
    let result = engine.execute_plan(&plans[0]).await.expect("range join");
    assert_eq!(
        result.columns,
        [
            "i.id",
            "i.zeta",
            "i.alpha",
            "tags.tid",
            "tags.weight",
            "tags.item_id"
        ]
    );
    assert_eq!(result.rows.len(), 2);
}
