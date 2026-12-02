// SPDX-License-Identifier: Apache-2.0

use nodedb_query::scan_filter::{FilterOp, ScanFilter};
use nodedb_types::columnar::{ColumnDef, ColumnType, StrictSchema};
use nodedb_types::{Namespace, RlsWriteCheck, Value};

use crate::query::engine::test_engine;
use crate::storage::engine::StorageEngine;

use super::{DocumentMutation, DocumentWriteOptions, execute_coordinated};

fn body(fields: &[(&str, Value)]) -> Vec<u8> {
    zerompk::to_msgpack_vec(&Value::Object(
        fields
            .iter()
            .map(|(name, value)| ((*name).into(), value.clone()))
            .collect(),
    ))
    .expect("body")
}

fn predicate(field: &str, value: Value) -> RlsWriteCheck {
    RlsWriteCheck::Predicate(
        zerompk::to_msgpack_vec(&vec![ScanFilter {
            field: field.into(),
            op: FilterOp::Eq,
            value,
            clauses: Vec::new(),
            expr: None,
        }])
        .expect("predicate"),
    )
}

#[tokio::test]
async fn native_batch_denial_keeps_source_and_pending_queue_empty() {
    let engine = test_engine().await;
    let check = predicate("owner", Value::String("alice".into()));
    let result = execute_coordinated(
        &engine,
        None,
        "docs",
        vec![
            DocumentMutation::Insert {
                id: "a".into(),
                body: body(&[("owner", Value::String("alice".into()))]),
                if_absent: false,
                valid_time: Default::default(),
            },
            DocumentMutation::Insert {
                id: "b".into(),
                body: body(&[("owner", Value::String("bob".into()))]),
                if_absent: false,
                valid_time: Default::default(),
            },
        ],
        DocumentWriteOptions {
            write_check: &check,
            ..DocumentWriteOptions::local("INSERT")
        },
    )
    .await;
    assert!(matches!(
        result,
        Err(crate::error::LiteError::AuthorizationDenied { .. })
    ));
    let crdt = engine.crdt.lock().expect("crdt");
    assert!(!crdt.exists("docs", "a"));
    assert!(!crdt.exists("docs", "b"));
    assert!(crdt.pending_deltas().is_empty());
}

#[tokio::test]
async fn native_merge_policy_observes_preserved_owner_and_public_identity() {
    let engine = test_engine().await;
    execute_coordinated(
        &engine,
        None,
        "docs",
        vec![DocumentMutation::Insert {
            id: "a".into(),
            body: body(&[
                ("owner", Value::String("alice".into())),
                ("n", Value::Integer(1)),
            ]),
            if_absent: false,
            valid_time: Default::default(),
        }],
        DocumentWriteOptions::local("INSERT"),
    )
    .await
    .expect("insert");
    let check = predicate("owner", Value::String("alice".into()));
    execute_coordinated(
        &engine,
        None,
        "docs",
        vec![DocumentMutation::Upsert {
            id: "a".into(),
            body: body(&[("n", Value::Integer(2))]),
            on_conflict_updates: Vec::new(),
            valid_time: Default::default(),
        }],
        DocumentWriteOptions {
            write_check: &check,
            ..DocumentWriteOptions::local("UPSERT")
        },
    )
    .await
    .expect("merged owner passes");
    let identity = predicate("id", Value::String("a".into()));
    execute_coordinated(
        &engine,
        None,
        "docs",
        vec![DocumentMutation::Upsert {
            id: "a".into(),
            body: body(&[("n", Value::Integer(3))]),
            on_conflict_updates: Vec::new(),
            valid_time: Default::default(),
        }],
        DocumentWriteOptions {
            write_check: &identity,
            ..DocumentWriteOptions::local("UPSERT")
        },
    )
    .await
    .expect("virtual public id passes");
}

async fn strict_engine() -> crate::query::engine::LiteQueryEngine<crate::PagedbStorageMem> {
    let engine = test_engine().await;
    let mut generated = ColumnDef::required("twice", ColumnType::Int64);
    generated.generated_expr = Some("n * 2".into());
    generated.generated_deps = vec!["n".into()];
    let schema = StrictSchema::new(vec![
        ColumnDef::required("key", ColumnType::Int64).with_primary_key(),
        ColumnDef::nullable("owner", ColumnType::String).with_default("'alice'"),
        ColumnDef::required("n", ColumnType::Int64).with_default("4"),
        generated,
    ])
    .expect("schema");
    engine
        .strict
        .create_collection("typed", schema)
        .await
        .expect("strict collection");
    engine
}

#[tokio::test]
async fn strict_policy_observes_coercion_defaults_and_generated_cells() {
    let engine = strict_engine().await;
    let check = predicate("twice", Value::Integer(12));
    execute_coordinated(
        &engine,
        None,
        "typed",
        vec![DocumentMutation::Insert {
            id: "1".into(),
            body: body(&[("n", Value::String("6".into()))]),
            if_absent: false,
            valid_time: Default::default(),
        }],
        DocumentWriteOptions {
            write_check: &check,
            ..DocumentWriteOptions::local("INSERT")
        },
    )
    .await
    .expect("materialized candidate passes");
    assert_eq!(
        engine
            .strict
            .get("typed", &Value::Integer(1))
            .await
            .expect("read"),
        Some(vec![
            Value::Integer(1),
            Value::String("alice".into()),
            Value::Integer(6),
            Value::Integer(12),
        ])
    );
}

#[tokio::test]
async fn strict_batch_denial_keeps_all_source_bytes_absent() {
    let engine = strict_engine().await;
    let check = predicate("twice", Value::Integer(8));
    let result = execute_coordinated(
        &engine,
        None,
        "typed",
        vec![
            DocumentMutation::Insert {
                id: "1".into(),
                body: body(&[]),
                if_absent: false,
                valid_time: Default::default(),
            },
            DocumentMutation::Insert {
                id: "2".into(),
                body: body(&[("n", Value::Integer(5))]),
                if_absent: false,
                valid_time: Default::default(),
            },
        ],
        DocumentWriteOptions {
            write_check: &check,
            ..DocumentWriteOptions::local("INSERT")
        },
    )
    .await;
    assert!(matches!(
        result,
        Err(crate::error::LiteError::AuthorizationDenied { .. })
    ));
    assert!(
        engine
            .storage
            .scan_prefix(Namespace::Strict, b"typed:")
            .await
            .expect("source")
            .is_empty()
    );
    assert!(
        engine
            .storage
            .scan_prefix(Namespace::StrictHistory, b"typed:")
            .await
            .expect("history")
            .is_empty()
    );
}

#[tokio::test]
async fn strict_partial_merge_preserves_nulls_and_recomputes_generated_cells() {
    let engine = strict_engine().await;
    execute_coordinated(
        &engine,
        None,
        "typed",
        vec![DocumentMutation::Insert {
            id: "1".into(),
            body: body(&[("owner", Value::Null)]),
            if_absent: false,
            valid_time: Default::default(),
        }],
        DocumentWriteOptions::local("INSERT"),
    )
    .await
    .expect("insert");
    execute_coordinated(
        &engine,
        None,
        "typed",
        vec![DocumentMutation::Upsert {
            id: "1".into(),
            body: body(&[("n", Value::Integer(7))]),
            on_conflict_updates: Vec::new(),
            valid_time: Default::default(),
        }],
        DocumentWriteOptions::local("UPSERT"),
    )
    .await
    .expect("merge");
    assert_eq!(
        engine
            .strict
            .get("typed", &Value::Integer(1))
            .await
            .expect("read"),
        Some(vec![
            Value::Integer(1),
            Value::Null,
            Value::Integer(7),
            Value::Integer(14),
        ])
    );
}
