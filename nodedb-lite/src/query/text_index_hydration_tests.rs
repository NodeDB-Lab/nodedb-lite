// SPDX-License-Identifier: Apache-2.0
//! Native public labels never replace typed source fields or internal identities.

use super::*;
use crate::engine::fts::ordinal_admission::SystemStamp;
use crate::engine::fts::{TextSearchRequest, search::text_search_hits};
use crate::storage::publish_hook::UNNUMBERED_COMMIT;
use nodedb_types::columnar::{
    ColumnDef, ColumnType, ColumnarProfile, ColumnarSchema, StrictSchema,
};
use std::collections::HashSet;

fn string(value: &str) -> Value {
    Value::String(value.into())
}

#[tokio::test]
async fn strict_custom_primary_key_keeps_the_declared_id_field() {
    let engine = crate::query::engine::test_engine().await;
    let schema = StrictSchema::new(vec![
        ColumnDef::required("code", ColumnType::Int64).with_primary_key(),
        ColumnDef::required("id", ColumnType::String),
        ColumnDef::required("body", ColumnType::String),
    ])
    .unwrap();
    engine
        .strict
        .create_collection("typed", schema)
        .await
        .unwrap();
    let values = vec![
        Value::Integer(42),
        string("declared-id"),
        string("searchterm"),
    ];
    engine
        .strict
        .insert_rows(
            crate::engine::fts::ordinal_admission::OrdinalAdmission::for_tests(),
            "typed",
            std::slice::from_ref(&values),
        )
        .await
        .unwrap();
    let id = engine.strict.storage_id_for_row("typed", &values).unwrap();
    let body = Value::Object(std::collections::HashMap::from([
        ("code".into(), Value::Integer(42)),
        ("id".into(), string("declared-id")),
        ("body".into(), string("searchterm")),
    ]));
    super::super::prepare_strict_derived_publication(
        &engine,
        "typed",
        &[(id.as_str(), Some(body))],
        crate::engine::fts::manager::TextStamp::transient(100),
        false,
    )
    .await
    .unwrap()
    .expose(UNNUMBERED_COMMIT)
    .handle();
    let allowed = HashSet::from(["42".into()]);
    let canonical = native_text_allowed_ids(&engine, "typed", Some(&allowed))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(canonical, HashSet::from([id.clone()]));
    let params = Default::default();
    let mut hits = text_search_hits(
        &engine.fts_state,
        &TextSearchRequest {
            collection: "typed",
            field: "body",
            query: "searchterm",
            top_k: 10,
            params: &params,
            allowed_ids: Some(&canonical),
        },
    )
    .unwrap();
    assert_eq!(hits[0].id, id);
    let score = hits[0].distance;
    hydrate_native_text_hits(&engine, "typed", &mut hits)
        .await
        .unwrap();
    assert_eq!(hits[0].id, "42");
    assert_eq!(hits[0].metadata["id"], string("declared-id"));
    assert_eq!(hits[0].metadata["code"], Value::Integer(42));
    assert_eq!(hits[0].distance, score);
    assert!(score.is_finite());
}

#[tokio::test]
async fn colliding_composite_labels_keep_every_distinct_native_match() {
    let engine = crate::query::engine::test_engine().await;
    let schema = ColumnarSchema::new(vec![
        ColumnDef::required("tenant", ColumnType::String).with_primary_key(),
        ColumnDef::required("code", ColumnType::String).with_primary_key(),
        ColumnDef::required("id", ColumnType::Int64),
        ColumnDef::required("body", ColumnType::String),
    ])
    .unwrap();
    engine
        .columnar
        .create_collection("composite", schema, ColumnarProfile::Plain, false)
        .await
        .unwrap();
    let guard = engine.fts_state.admit_mutation().await.unwrap();
    let mut prepared = engine.columnar.prepare_mutation("composite").await.unwrap();
    let rows = prepared
        .insert_rows(
            "composite",
            vec![
                vec![
                    string("a:b"),
                    string("c"),
                    Value::Integer(11),
                    string("sharedterm first"),
                ],
                vec![
                    string("a"),
                    string("b:c"),
                    Value::Integer(12),
                    string("sharedterm second"),
                ],
            ],
            true,
            false,
            SystemStamp::At(100),
        )
        .unwrap();
    crate::query::document_ops::source_commit::commit_prepared_columnar(
        &engine,
        guard.permit(),
        "composite",
        prepared,
        &rows,
        &[],
    )
    .await
    .unwrap();
    guard.finish(Ok::<(), LiteError>(())).unwrap();
    let allowed = HashSet::from(["a:b:c".into()]);
    let canonical = native_text_allowed_ids(&engine, "composite", Some(&allowed))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(canonical.len(), 2);
    let params = Default::default();
    let mut hits = text_search_hits(
        &engine.fts_state,
        &TextSearchRequest {
            collection: "composite",
            field: "body",
            query: "sharedterm",
            top_k: 10,
            params: &params,
            allowed_ids: Some(&canonical),
        },
    )
    .unwrap();
    assert_eq!(hits.len(), 2);
    assert_ne!(hits[0].id, hits[1].id);
    let scores: Vec<_> = hits.iter().map(|hit| hit.distance).collect();
    hydrate_native_text_hits(&engine, "composite", &mut hits)
        .await
        .unwrap();
    assert!(hits.iter().all(|hit| hit.id == "a:b:c"));
    assert_eq!(
        hits.iter().map(|hit| hit.distance).collect::<Vec<_>>(),
        scores
    );
    assert!(scores.iter().all(|score| score.is_finite()));
    let mut actual: Vec<_> = hits.iter().map(|hit| hit.metadata["id"].clone()).collect();
    actual.sort_by_key(|value| match value {
        Value::Integer(value) => *value,
        _ => 0,
    });
    assert_eq!(actual, [Value::Integer(11), Value::Integer(12)]);
}
