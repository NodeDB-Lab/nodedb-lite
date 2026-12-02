// SPDX-License-Identifier: Apache-2.0

use std::collections::HashMap;
use std::sync::Arc;

use nodedb_types::columnar::{ColumnDef, ColumnType, StrictSchema};
use nodedb_types::{Namespace, Value};

use super::engine::{CollectionState, StrictEngine};
use crate::engine::fts::ordinal_admission::OrdinalAdmission;
use crate::error::LiteError;
use crate::storage::engine::{StorageEngine, WriteOp};
use crate::storage::pagedb_storage::PagedbStorageMem;

fn state(types: &[ColumnType]) -> CollectionState {
    let columns = types
        .iter()
        .enumerate()
        .map(|(index, kind)| ColumnDef::required(format!("k{index}"), *kind).with_primary_key())
        .collect();
    CollectionState::new(StrictSchema::new(columns).unwrap())
}

fn text(value: &str) -> Value {
    Value::String(value.into())
}
fn composite(a: &str, b: &str) -> Value {
    Value::Array(vec![text(a), text(b)])
}

#[test]
fn component_boundaries_preserve_distinct_keys_and_lexical_order() {
    let state = state(&[ColumnType::String, ColumnType::String]);
    let rows = [vec![text("a"), text("bc")], vec![text("ab"), text("c")]];
    let first = state.storage_key("rows", &rows[0]).unwrap();
    let second = state.storage_key("rows", &rows[1]).unwrap();
    assert!(first < second);
    let ids = rows
        .iter()
        .map(|row| state.key_from_row(row).unwrap().storage_id().unwrap())
        .collect::<Vec<_>>();
    assert_ne!(ids[0], ids[1]);
    for row in [
        vec![text("a\0"), text("b")],
        vec![text("a"), text("\0b")],
        vec![text(""), text("")],
    ] {
        assert_ne!(first, state.storage_key("rows", &row).unwrap());
    }
}

#[test]
fn typed_keys_preserve_exact_numbers_bytes_and_uuid_normalization() {
    let integers = state(&[ColumnType::Int64]);
    let keys = [
        i64::MIN,
        -1,
        0,
        1,
        9_007_199_254_740_992,
        9_007_199_254_740_993,
        i64::MAX,
    ]
    .into_iter()
    .map(|value| {
        integers
            .storage_key_from_pk("n", &Value::Integer(value))
            .unwrap()
    })
    .collect::<Vec<_>>();
    assert!(keys.windows(2).all(|pair| pair[0] < pair[1]));
    let bytes = state(&[ColumnType::Bytes, ColumnType::Bytes]);
    assert_ne!(
        bytes
            .storage_key("b", &[Value::Bytes(vec![0, 1]), Value::Bytes(vec![2])])
            .unwrap(),
        bytes
            .storage_key("b", &[Value::Bytes(vec![0]), Value::Bytes(vec![1, 2])])
            .unwrap()
    );
    let uuids = state(&[ColumnType::Uuid]);
    assert_eq!(
        uuids
            .storage_key_from_pk("u", &text("550E8400-E29B-41D4-A716-446655440000"))
            .unwrap(),
        uuids
            .storage_key_from_pk(
                "u",
                &Value::Uuid("550e8400-e29b-41d4-a716-446655440000".into())
            )
            .unwrap()
    );
    assert!(matches!(
        integers.storage_key_from_pk("n", &Value::Null),
        Err(LiteError::BadRequest { .. })
    ));
    assert!(matches!(
        bytes.storage_key_from_pk("b", &Value::Bytes(vec![0])),
        Err(LiteError::BadRequest { .. })
    ));
}

#[test]
fn decimal_keys_sort_exactly_and_collapse_equal_scales() {
    let state = state(&[ColumnType::Decimal(None)]);
    let key = |input: &str| {
        state
            .storage_key_from_pk("d", &Value::Decimal(input.parse().unwrap()))
            .unwrap()
    };
    let keys = [
        "-79228162514264337593543950335",
        "-10",
        "-1.01",
        "-1",
        "-0.0000000000000000000000000001",
        "0",
        "0.0000000000000000000000000001",
        "1",
        "1.01",
        "10",
        "79228162514264337593543950335",
    ]
    .into_iter()
    .map(key)
    .collect::<Vec<_>>();
    assert!(keys.windows(2).all(|pair| pair[0] < pair[1]));
    assert_eq!(key("1"), key("1.000"));
    assert_ne!(key("9007199254740992"), key("9007199254740993"));
}

#[tokio::test]
async fn composite_crud_and_internal_hydration_survive_restore() {
    let storage = Arc::new(PagedbStorageMem::open_in_memory().await.unwrap());
    let engine = StrictEngine::new(storage.clone());
    let schema = StrictSchema::new(vec![
        ColumnDef::required("a", ColumnType::String).with_primary_key(),
        ColumnDef::required("b", ColumnType::String).with_primary_key(),
        ColumnDef::nullable("body", ColumnType::String),
    ])
    .unwrap();
    engine.create_collection("rows", schema).await.unwrap();
    let row1 = vec![text("ab"), text("c"), text("one")];
    let row2 = vec![text("a"), text("bc"), text("two")];
    engine
        .insert_rows(
            OrdinalAdmission::for_tests(),
            "rows",
            &[row1.clone(), row2.clone()],
        )
        .await
        .unwrap();
    let id = engine.storage_id_for_row("rows", &row2).unwrap();
    assert_eq!(
        engine.row_by_doc_id("rows", &id).await.unwrap(),
        Some(row2.clone())
    );
    assert!(
        engine
            .update(
                OrdinalAdmission::for_tests(),
                "rows",
                &composite("ab", "c"),
                &HashMap::from([("body".into(), text("changed"))])
            )
            .await
            .unwrap()
    );
    assert!(matches!(
        engine.get("rows", &text("ab")).await,
        Err(LiteError::BadRequest { .. })
    ));
    let restored = StrictEngine::restore(storage).await.unwrap();
    assert_eq!(
        restored.get("rows", &composite("a", "bc")).await.unwrap(),
        Some(row2)
    );
    assert!(
        restored
            .delete(OrdinalAdmission::for_tests(), "rows", &composite("ab", "c"))
            .await
            .unwrap()
    );
    assert_eq!(restored.count("rows").await.unwrap(), 1);
}

#[tokio::test]
async fn restore_and_reads_reject_keys_that_disagree_with_rows() {
    let storage = Arc::new(PagedbStorageMem::open_in_memory().await.unwrap());
    let engine = StrictEngine::new(storage.clone());
    let schema = StrictSchema::new(vec![
        ColumnDef::required("id", ColumnType::String).with_primary_key(),
    ])
    .unwrap();
    engine.create_collection("rows", schema).await.unwrap();
    let state = engine.get_state("rows").unwrap();
    let tuple = state.encoder.encode(&[text("one")]).unwrap();
    storage
        .batch_write(&[WriteOp::Put {
            ns: Namespace::Strict,
            key: b"rows:one".to_vec(),
            value: tuple.clone(),
        }])
        .await
        .unwrap();
    let before = storage.scan_prefix(Namespace::Strict, b"").await.unwrap();
    let meta_before = storage.scan_prefix(Namespace::Meta, b"").await.unwrap();
    assert!(matches!(
        StrictEngine::restore(storage.clone()).await,
        Err(LiteError::Corrupted { .. })
    ));
    assert_eq!(
        storage.scan_prefix(Namespace::Strict, b"").await.unwrap(),
        before
    );
    assert_eq!(
        storage.scan_prefix(Namespace::Meta, b"").await.unwrap(),
        meta_before
    );
    storage
        .delete(Namespace::Strict, b"rows:one")
        .await
        .unwrap();
    let key = state.storage_key_from_pk("rows", &text("two")).unwrap();
    storage.put(Namespace::Strict, &key, &tuple).await.unwrap();
    assert!(matches!(
        engine.get("rows", &text("two")).await,
        Err(LiteError::Corrupted { .. })
    ));
}

#[tokio::test]
async fn collection_authority_isolates_colon_names_and_their_history() {
    let storage = Arc::new(PagedbStorageMem::open_in_memory().await.unwrap());
    let engine = StrictEngine::new(storage.clone());
    let schema = StrictSchema::new_bitemporal(vec![
        ColumnDef::required("id", ColumnType::String).with_primary_key(),
    ])
    .unwrap();
    let row = vec![
        Value::Integer(0),
        Value::Integer(0),
        Value::Integer(i64::MAX),
        text("same"),
    ];
    for collection in ["a", "a:b"] {
        engine
            .create_collection(collection, schema.clone())
            .await
            .unwrap();
        engine
            .insert(OrdinalAdmission::for_tests(), collection, &row)
            .await
            .unwrap();
    }
    let restored = StrictEngine::restore(storage.clone()).await.unwrap();
    assert_eq!(restored.count("a").await.unwrap(), 1);
    assert_eq!(restored.count("a:b").await.unwrap(), 1);
    assert!(
        restored
            .delete(OrdinalAdmission::for_tests(), "a", &text("same"))
            .await
            .unwrap()
    );
    assert!(restored.get("a:b", &text("same")).await.unwrap().is_some());
    assert_eq!(
        restored
            .rows_at("a:b", nodedb_columnar::VersionCut::All, None)
            .await
            .unwrap()
            .len(),
        1
    );
    restored.drop_collection("a").await.unwrap();
    let reopened = StrictEngine::restore(storage).await.unwrap();
    assert_eq!(reopened.list_rows("a:b").await.unwrap().len(), 1);
}

#[tokio::test]
async fn named_field_ranges_on_composite_rows_sort_before_limit_and_exclude_upper_bound() {
    let db = crate::NodeDbLite::open(PagedbStorageMem::open_in_memory().await.unwrap())
        .await
        .unwrap();
    let strict = db.strict_engine();
    strict
        .create_collection(
            "ranges",
            StrictSchema::new(vec![
                ColumnDef::required("a", ColumnType::String).with_primary_key(),
                ColumnDef::required("b", ColumnType::String).with_primary_key(),
                ColumnDef::nullable("rank", ColumnType::Int64),
            ])
            .unwrap(),
        )
        .await
        .unwrap();
    strict
        .insert_rows(
            OrdinalAdmission::for_tests(),
            "ranges",
            &[
                vec![text("a"), text("a"), Value::Integer(30)],
                vec![text("a"), text("b"), Value::Integer(20)],
                vec![text("b"), text("a"), Value::Integer(10)],
            ],
        )
        .await
        .unwrap();
    let result = crate::query::document_ops::reads::range_scan(
        &db.query_engine,
        "ranges",
        "rank",
        Some(b"10"),
        Some(b"30"),
        1,
    )
    .await
    .unwrap();
    assert_eq!(
        result.rows,
        vec![vec![text("b"), text("a"), Value::Integer(10)]]
    );
    let all = crate::query::document_ops::reads::range_scan(
        &db.query_engine,
        "ranges",
        "rank",
        Some(b"10"),
        Some(b"30"),
        10,
    )
    .await
    .unwrap();
    assert_eq!(all.rows.len(), 2);
}

#[test]
fn key_tail_is_the_bytes_after_the_collection_prefix() {
    for collection in ["rows", "a\0b\0"] {
        let mut key = super::key::collection_prefix(collection);
        let prefix_len = key.len();
        key.extend_from_slice(b"\xffSK\x04pk\x00\x01");
        assert_eq!(
            super::key::key_tail(collection, &key),
            &key[prefix_len..],
            "{collection:?}"
        );
    }
}
