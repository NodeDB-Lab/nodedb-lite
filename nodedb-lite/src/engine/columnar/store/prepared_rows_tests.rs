// SPDX-License-Identifier: Apache-2.0
//! Candidate row selection, complete-key replacement, and source ownership.

use super::{segment_test_storage::SegmentFaultStorage, state::ColumnarEngine};
use crate::engine::fts::ordinal_admission::SystemStamp;
use crate::{
    error::LiteError,
    query::engine::{test_governor, test_scoped_memory},
};
use nodedb_types::{
    Value,
    columnar::{ColumnDef, ColumnType, ColumnarProfile, ColumnarSchema},
};
use std::sync::Arc;

fn row(a: &str, b: &str, amount: i64) -> Vec<Value> {
    vec![
        Value::Null,
        Value::Null,
        Value::Null,
        Value::String(a.into()),
        Value::String(b.into()),
        Value::Integer(amount),
    ]
}

async fn setup() -> (
    Arc<SegmentFaultStorage>,
    ColumnarEngine<SegmentFaultStorage>,
) {
    let storage = Arc::new(SegmentFaultStorage::open().await);
    let governor = test_governor();
    let engine = ColumnarEngine::new(
        Arc::clone(&storage),
        test_scoped_memory(&governor, nodedb_mem::EngineId::Columnar),
    );
    let schema = ColumnarSchema::new(vec![
        ColumnDef::required("a", ColumnType::String).with_primary_key(),
        ColumnDef::required("b", ColumnType::String).with_primary_key(),
        ColumnDef::required("amount", ColumnType::Int64),
    ])
    .expect("schema");
    engine
        .create_collection("c", schema, ColumnarProfile::Plain, true)
        .await
        .expect("collection");
    engine
        .insert_durable_batch(
            "c",
            vec![row("ab", "c", 10), row("a", "bc", 20)],
            false,
            false,
            SystemStamp::At(10),
        )
        .await
        .expect("rows");
    engine.flush_collection("c").await.expect("flush");
    (storage, engine)
}

#[tokio::test]
async fn selected_candidate_rows_keep_complete_keys_through_replace_delete_and_reopen() {
    let (storage, engine) = setup().await;
    let mut prepared = engine.prepare_mutation("c").await.expect("candidate");
    let rows = prepared
        .current_rows(storage.as_ref(), "c")
        .await
        .expect("candidate rows");
    assert_eq!(rows.len(), 2);
    let prior = row("ab", "c", 10);
    let replacement = prepared
        .replace_row("c", &prior, row("ab", "c", 15), 100)
        .expect("replace");
    prepared
        .delete_row("c", &row("a", "bc", 20), 101)
        .expect("delete");
    assert_eq!(prepared.effects.len(), 2);
    assert_eq!(prepared.effects[0].values, Some(replacement.clone()));
    assert_eq!(prepared.effects[0].ordinal, 100);
    assert_eq!(prepared.effects[1].values, None);
    assert_eq!(
        super::identity::storage_id_for_encoded_key(&prepared.effects[1].encoded_key),
        engine
            .storage_id_for_key(
                "c",
                &[Value::String("a".into()), Value::String("bc".into())]
            )
            .expect("deleted key")
    );
    assert_eq!(prepared.effects[1].ordinal, 101);
    assert_eq!(
        prepared
            .current_rows(storage.as_ref(), "c")
            .await
            .expect("candidate rows"),
        vec![replacement.clone()]
    );
    assert_eq!(engine.list_rows("c").await.expect("live rows").len(), 2);
    engine
        .commit_prepared("c", prepared, std::slice::from_ref(&replacement))
        .await
        .expect("commit");
    let governor = test_governor();
    let restored = ColumnarEngine::restore(
        storage,
        test_scoped_memory(&governor, nodedb_mem::EngineId::Columnar),
    )
    .await
    .expect("restore");
    assert_eq!(
        restored.list_rows("c").await.expect("rows"),
        vec![replacement]
    );
    assert_eq!(
        restored
            .scan_versions("c", nodedb_columnar::VersionCut::All)
            .await
            .expect("history")
            .len(),
        3
    );
}

#[tokio::test]
async fn source_participant_rejects_a_candidate_from_another_owner() {
    let (_, first) = setup().await;
    let (_, second) = setup().await;
    let candidate = first.prepare_mutation("c").await.expect("candidate");
    let error = match second
        .prepare_source_commit("c", candidate, &[], Vec::new())
        .await
    {
        Ok(_) => panic!("foreign candidate accepted"),
        Err(error) => error,
    };
    assert!(matches!(error, LiteError::BadRequest { .. }));
    assert_eq!(second.list_rows("c").await.expect("rows").len(), 2);
    assert_eq!(first.list_rows("c").await.expect("rows").len(), 2);
}

#[tokio::test]
async fn inserted_postimages_and_effects_keep_native_values_and_original_offsets() {
    let storage = Arc::new(SegmentFaultStorage::open().await);
    let governor = test_governor();
    let engine = ColumnarEngine::new(
        storage,
        test_scoped_memory(&governor, nodedb_mem::EngineId::Columnar),
    );
    let schema = ColumnarSchema::new(vec![
        ColumnDef::required("id", ColumnType::Int64).with_primary_key(),
        ColumnDef::required("amount", ColumnType::Float64),
    ])
    .expect("schema");
    engine
        .create_collection("c", schema, ColumnarProfile::Plain, true)
        .await
        .expect("collection");
    let row = |id, amount| {
        vec![
            Value::Null,
            Value::Null,
            Value::Null,
            Value::Integer(id),
            Value::Integer(amount),
        ]
    };
    let stored = |stamp, id, amount| {
        vec![
            Value::Integer(stamp),
            Value::Integer(i64::MIN),
            Value::Integer(i64::MAX),
            Value::Integer(id),
            Value::Float(amount),
        ]
    };
    engine
        .insert("c", &row(1, 1), 10)
        .await
        .expect("initial row");
    let mut candidate = engine.prepare_mutation("c").await.expect("candidate");
    let actual = candidate
        .insert_rows(
            "c",
            vec![row(1, 2), row(2, 3), row(2, 4), row(3, 5)],
            true,
            true,
            SystemStamp::At(100),
        )
        .expect("insert rows");
    assert_eq!(actual, vec![stored(101, 2, 3.0), stored(103, 3, 5.0)]);
    assert_eq!(
        candidate
            .effects
            .iter()
            .map(|effect| effect.ordinal)
            .collect::<Vec<_>>(),
        vec![101, 103]
    );
    assert_eq!(
        candidate
            .effects
            .iter()
            .map(|effect| effect.values.clone())
            .collect::<Vec<_>>(),
        actual.iter().cloned().map(Some).collect::<Vec<_>>()
    );
    let repeated = candidate
        .insert_rows(
            "c",
            vec![row(2, 6), row(2, 7)],
            false,
            false,
            SystemStamp::At(200),
        )
        .expect("repeated rows");
    assert_eq!(repeated, vec![stored(200, 2, 6.0), stored(201, 2, 7.0)]);
    assert_eq!(candidate.effects[2].ordinal, 200);
    assert_eq!(candidate.effects[3].ordinal, 201);
    assert_eq!(candidate.effects[2].values, Some(repeated[0].clone()));
    assert_eq!(candidate.effects[3].values, Some(repeated[1].clone()));
}
