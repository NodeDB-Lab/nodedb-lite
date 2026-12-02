// SPDX-License-Identifier: Apache-2.0

use std::collections::HashMap;
use std::sync::Arc;

use nodedb_sql::temporal::{TemporalScope, ValidTime};
use nodedb_sql::types::SqlPlan;
use nodedb_types::{NANOS_PER_MS, SystemTimeScope, Value};

use crate::PagedbStorageMem;
use crate::engine::document::history::ops::{versioned_put, versioned_tombstone};
use crate::query::catalog::LiteCatalog;
use crate::query::engine::{LiteQueryEngine, test_engine};
use crate::query::statement_rows::{ExecutionContext, RowShape};

fn text(value: &str) -> Value {
    Value::String(value.into())
}

async fn plan(engine: &LiteQueryEngine<PagedbStorageMem>, sql: &str) -> SqlPlan {
    let metas = crate::nodedb::collection::ddl::load_persisted_collection_metas(&*engine.storage)
        .await
        .expect("collection metadata");
    let catalog = LiteCatalog::new(
        Arc::clone(&engine.crdt),
        Arc::clone(&engine.strict),
        Arc::clone(&engine.columnar),
        metas,
    )
    .with_indexes(Arc::clone(&engine.indexes));
    nodedb_sql::plan_sql(sql, &catalog)
        .expect("SQL plan")
        .remove(0)
}

async fn indexed_plan(engine: &LiteQueryEngine<PagedbStorageMem>, sql: &str) -> SqlPlan {
    let plan = plan(engine, sql).await;
    let mut source = &plan;
    while let SqlPlan::Subquery { input, .. } = source {
        source = input;
    }
    let SqlPlan::DocumentIndexLookup(lookup) = source else {
        panic!("expected DocumentIndexLookup: {plan:?}");
    };
    assert_eq!(lookup.temporal.system_time, SystemTimeScope::AsOf(150));
    plan
}

async fn put_history(
    engine: &LiteQueryEngine<PagedbStorageMem>,
    id: &str,
    ms: i64,
    fields: &[(&str, Value)],
) {
    let body = Value::Object(
        fields
            .iter()
            .map(|(k, v)| ((*k).into(), v.clone()))
            .collect(),
    );
    let bytes = nodedb_types::json_msgpack::value_to_msgpack(&body).expect("history body");
    versioned_put(
        &*engine.storage,
        "docs",
        id,
        &bytes,
        ms * NANOS_PER_MS,
        None,
        None,
    )
    .await
    .expect("history version");
}

async fn history_engine() -> LiteQueryEngine<PagedbStorageMem> {
    let engine = test_engine().await;
    for sql in [
        "CREATE COLLECTION docs WITH (bitemporal=true)",
        "INSERT INTO docs (id, category, rank, flag) VALUES ('a', 'current', 99, 'keep'), ('b', 'current', 99, 'keep'), ('c', 'current', 99, 'skip'), ('d', 'current', 99, 'keep')",
    ] {
        engine.execute_sql(sql).await.expect("current rows");
    }
    for (id, rank, flag) in [
        ("a", 1, "keep"),
        ("b", 3, "keep"),
        ("c", 4, "skip"),
        ("d", 2, "keep"),
    ] {
        put_history(
            &engine,
            id,
            100,
            &[
                ("category", text("old")),
                ("rank", Value::Integer(rank)),
                ("flag", text(flag)),
                (
                    "profile",
                    Value::Object(HashMap::from([("name".into(), text("MiXeD"))])),
                ),
                ("document", text("{\"hidden\":999}")),
                ("data", text("literal data")),
            ],
        )
        .await;
        put_history(
            &engine,
            id,
            200,
            &[
                ("category", text("current")),
                ("rank", Value::Integer(99)),
                ("flag", text(flag)),
            ],
        )
        .await;
    }
    for sql in [
        "CREATE INDEX by_category ON docs(category)",
        "CREATE INDEX by_flag ON docs(flag)",
        "CREATE INDEX by_profile ON docs(\"$.profile.name\") COLLATE NOCASE",
        "UPDATE docs SET category = 'updated' WHERE id = 'b'",
        "DELETE FROM docs WHERE id = 'a'",
    ] {
        engine.execute_sql(sql).await.expect("current indexes");
    }
    versioned_tombstone(&*engine.storage, "docs", "a", 300 * NANOS_PER_MS, None)
        .await
        .expect("historical delete");
    engine
}

#[tokio::test]
async fn indexed_as_of_reads_versions_excluded_by_current_index() {
    let engine = history_engine().await;
    assert!(
        engine
            .execute_sql("SELECT id FROM docs WHERE category = 'old'")
            .await
            .expect("current index")
            .rows
            .is_empty()
    );
    let sql =
        "SELECT id, category FROM docs AS OF SYSTEM TIME 150 WHERE category = 'old' ORDER BY id";
    let plan = indexed_plan(&engine, sql).await;
    let result = engine
        .execute_plan(&plan)
        .await
        .expect("historical equality");
    assert_eq!(
        result.rows,
        ["a", "b", "c", "d"].map(|id| vec![text(id), text("old")])
    );
    let no_match = indexed_plan(
        &engine,
        "SELECT id FROM docs AS OF SYSTEM TIME 150 WHERE category = 'current'",
    )
    .await;
    assert!(
        engine
            .execute_plan(&no_match)
            .await
            .expect("historical mismatch")
            .rows
            .is_empty()
    );
    let before = plan_with_scope(
        plan.clone(),
        TemporalScope {
            system_time: SystemTimeScope::AsOf(50),
            valid_time: ValidTime::Any,
        },
    );
    assert!(
        engine
            .execute_plan(&before)
            .await
            .expect("before first version")
            .rows
            .is_empty()
    );
    let deleted = plan_with_scope(
        plan,
        TemporalScope {
            system_time: SystemTimeScope::AsOf(350),
            valid_time: ValidTime::Any,
        },
    );
    assert!(
        engine
            .execute_plan(&deleted)
            .await
            .expect("after old versions")
            .rows
            .is_empty()
    );
}

fn plan_with_scope(mut plan: SqlPlan, temporal: TemporalScope) -> SqlPlan {
    let SqlPlan::DocumentIndexLookup(lookup) = &mut plan else {
        panic!("expected DocumentIndexLookup");
    };
    lookup.temporal = temporal;
    plan
}

#[tokio::test]
async fn historical_candidates_precede_residual_filters_and_query_tails() {
    let engine = history_engine().await;
    let plan = indexed_plan(&engine, "SELECT rank FROM docs AS OF SYSTEM TIME 150 WHERE category = 'old' AND rank > 1 ORDER BY rank DESC LIMIT 1 OFFSET 1").await;
    let result = engine
        .execute_plan(&plan)
        .await
        .expect("historical query tails");
    assert_eq!(result.columns, ["rank"]);
    assert_eq!(result.rows, vec![vec![Value::Integer(3)]]);
    let computed = indexed_plan(&engine, "SELECT rank + 10 AS score FROM docs AS OF SYSTEM TIME 150 WHERE category = 'old' AND rank > 1").await;
    let result = engine
        .execute_plan(&computed)
        .await
        .expect("computed projection");
    assert_eq!(result.columns, ["score"]);
    let mut scores: Vec<_> = result
        .rows
        .into_iter()
        .map(|row| row[0].as_i64().expect("score integer"))
        .collect();
    scores.sort();
    assert_eq!(scores, [12, 13, 14]);
    let empty = indexed_plan(
        &engine,
        "SELECT id FROM docs AS OF SYSTEM TIME 150 WHERE category = 'old' LIMIT 0",
    )
    .await;
    assert!(
        engine
            .execute_plan(&empty)
            .await
            .expect("zero limit")
            .rows
            .is_empty()
    );
    let mixed = indexed_plan(
        &engine,
        "SELECT *, rank + 10 AS score FROM docs AS OF SYSTEM TIME 150 WHERE category = 'old'",
    )
    .await;
    let public = engine
        .execute_rows(&mixed, ExecutionContext::default())
        .await
        .expect("mixed projection")
        .relational()
        .expect("public fields");
    let score = public
        .columns
        .iter()
        .position(|name| name == "score")
        .expect("score");
    assert_eq!(public.rows.len(), 4);
    let mut scores: Vec<_> = public
        .rows
        .iter()
        .map(|row| row[score].as_i64().expect("score integer"))
        .collect();
    scores.sort();
    assert_eq!(scores, [11, 12, 13, 14]);
}

#[tokio::test]
async fn historical_multi_index_equalities_keep_their_residual_semantics() {
    let engine = history_engine().await;
    let plan = indexed_plan(&engine, "SELECT id FROM docs AS OF SYSTEM TIME 150 WHERE category = 'old' AND flag = 'keep' ORDER BY id").await;
    let SqlPlan::DocumentIndexLookup(lookup) = &plan else {
        unreachable!()
    };
    assert_eq!(lookup.also.len(), 1);
    assert!(!lookup.filters.is_empty());
    let result = engine
        .execute_plan(&plan)
        .await
        .expect("residual indexed equality");
    assert_eq!(result.rows, ["a", "b", "d"].map(|id| vec![text(id)]));
}

#[tokio::test]
async fn historical_nested_case_insensitive_equality_needs_no_current_index() {
    let engine = history_engine().await;
    let plan = indexed_plan(
        &engine,
        "SELECT id FROM docs AS OF SYSTEM TIME 150 WHERE \"$.profile.name\" = 'MIXED' ORDER BY id",
    )
    .await;
    let SqlPlan::DocumentIndexLookup(lookup) = &plan else {
        unreachable!()
    };
    assert!(lookup.case_insensitive);
    engine
        .execute_sql("DROP INDEX by_profile")
        .await
        .expect("drop current index");
    let result = engine
        .execute_plan(&plan)
        .await
        .expect("historical nested equality");
    assert_eq!(result.rows, ["a", "b", "c", "d"].map(|id| vec![text(id)]));
}

#[tokio::test]
async fn historical_schemaless_star_preserves_literal_payload_fields() {
    let engine = history_engine().await;
    let plan = indexed_plan(
        &engine,
        "SELECT * FROM docs AS OF SYSTEM TIME 150 WHERE category = 'old' ORDER BY id LIMIT 1",
    )
    .await;
    let raw = engine
        .execute_rows(&plan, ExecutionContext::default())
        .await
        .expect("raw star");
    assert_eq!(raw.shape, RowShape::NativeDocumentEnvelope);
    assert_eq!(raw.result.columns, ["id", "document"]);
    let public = raw.relational().expect("public star");
    let column = |name| {
        public
            .columns
            .iter()
            .position(|column| column == name)
            .expect("public field")
    };
    assert_eq!(public.rows[0][column("document")], text("{\"hidden\":999}"));
    assert_eq!(public.rows[0][column("data")], text("literal data"));
    assert!(!public.columns.iter().any(|column| column == "hidden"));
}

#[tokio::test]
async fn temporal_dispatch_reads_all_versions_and_valid_time_without_current_ids() {
    let engine = history_engine().await;
    let base = indexed_plan(
        &engine,
        "SELECT id FROM docs AS OF SYSTEM TIME 150 WHERE category = 'old' ORDER BY id",
    )
    .await;
    for temporal in [
        TemporalScope {
            system_time: SystemTimeScope::AllVersions,
            valid_time: ValidTime::Any,
        },
        TemporalScope {
            system_time: SystemTimeScope::AsOf(150),
            valid_time: ValidTime::At(150),
        },
    ] {
        let direct = plan_with_scope(base.clone(), temporal);
        let result = engine
            .execute_plan(&direct)
            .await
            .expect("temporal dispatcher");
        assert_eq!(result.rows, ["a", "b", "c", "d"].map(|id| vec![text(id)]));
    }
    let range = plan_with_scope(
        base,
        TemporalScope {
            system_time: SystemTimeScope::AsOf(150),
            valid_time: ValidTime::Range(100, 200),
        },
    );
    assert!(matches!(
        engine.execute_plan(&range).await,
        Err(crate::LiteError::Unsupported { .. })
    ));
    let all = plan(
        &engine,
        "SELECT id FROM docs AS OF SYSTEM TIME NULL WHERE category = 'old' ORDER BY id",
    )
    .await;
    assert_eq!(
        engine
            .execute_plan(&all)
            .await
            .expect("SQL all versions")
            .rows,
        ["a", "b", "c", "d"].map(|id| vec![text(id)])
    );
}

#[tokio::test]
async fn historical_strict_rows_preserve_literal_document_and_data_columns() {
    use nodedb_types::columnar::{ColumnDef, ColumnType, StrictSchema};

    let engine = test_engine().await;
    engine
        .strict
        .create_collection(
            "typed",
            StrictSchema::new_bitemporal(vec![
                ColumnDef::required("id", ColumnType::String).with_primary_key(),
                ColumnDef::nullable("document", ColumnType::String),
                ColumnDef::nullable("data", ColumnType::Bytes),
            ])
            .expect("strict schema"),
        )
        .await
        .expect("strict collection");
    let document = text("{\"hidden\":999}");
    let data = Value::Bytes(
        zerompk::to_msgpack_vec(&Value::Object(HashMap::from([(
            "hidden".into(),
            Value::Integer(999),
        )])))
        .expect("literal data"),
    );
    engine
        .strict
        .insert(
            crate::engine::fts::ordinal_admission::OrdinalAdmission::for_tests(),
            "typed",
            &[
                Value::Integer(0),
                Value::Integer(i64::MIN),
                Value::Integer(i64::MAX),
                text("a"),
                document.clone(),
                data.clone(),
            ],
        )
        .await
        .expect("strict row");
    engine
        .execute_sql("CREATE INDEX by_document ON typed(document)")
        .await
        .expect("strict index");
    let current = plan(
        &engine,
        "SELECT document, data FROM typed WHERE document = '{\"hidden\":999}'",
    )
    .await;
    assert!(matches!(current, SqlPlan::DocumentIndexLookup(_)));
    engine
        .execute_sql("UPDATE typed SET document = 'current' WHERE id = 'a'")
        .await
        .expect("strict update");
    let historical = plan_with_scope(
        current,
        TemporalScope {
            system_time: SystemTimeScope::AllVersions,
            valid_time: ValidTime::Any,
        },
    );
    let result = engine
        .execute_plan(&historical)
        .await
        .expect("strict historical index");
    assert_eq!(result.columns, ["document", "data"]);
    assert_eq!(result.rows, vec![vec![document, data]]);
}

#[tokio::test]
async fn temporal_dispatch_preserves_non_bitemporal_refusal() {
    let engine = test_engine().await;
    for sql in [
        "CREATE COLLECTION plain",
        "INSERT INTO plain (id, value) VALUES ('a', 'old')",
        "CREATE INDEX by_value ON plain(value)",
    ] {
        engine.execute_sql(sql).await.expect("plain seed");
    }
    let current = plan(&engine, "SELECT id FROM plain WHERE value = 'old'").await;
    let historical = plan_with_scope(
        current,
        TemporalScope {
            system_time: SystemTimeScope::AsOf(150),
            valid_time: ValidTime::Any,
        },
    );
    let error = engine
        .execute_plan(&historical)
        .await
        .expect_err("history refusal");
    assert!(matches!(error, crate::LiteError::Unsupported { .. }));
    assert!(error.to_string().contains("not bitemporal"));
}
