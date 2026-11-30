// SPDX-License-Identifier: Apache-2.0

use super::common::index_key;
use super::statement::{VectorStatement, execute};
use super::write::DirectWriteArgs;
use crate::error::LiteError;
use crate::nodedb::LockExt;
use crate::query::document_ops::unit::DocumentWriteOptions;
use crate::query::engine::test_engine;
use nodedb_physical::physical_plan::{
    ReturningColumns, ReturningItem, ReturningSpec, UpdateValue, VectorDirectWriteIntent,
};
use nodedb_query::scan_filter::{FilterOp, ScanFilter};
use nodedb_types::{RlsWriteCheck, Surrogate, Value, VectorQuantization, VectorStorageDtype};
use std::collections::HashMap;

fn write(id: &str, owner: &str, intent: VectorDirectWriteIntent) -> DirectWriteArgs {
    DirectWriteArgs {
        collection: "vectors".into(),
        field: "embedding".into(),
        surrogate: Surrogate::ZERO,
        pk_bytes: id.as_bytes().to_vec(),
        vector: vec![0.125, 0.75],
        payload: zerompk::to_msgpack_vec(&HashMap::from([
            ("id".to_string(), Value::String(id.into())),
            ("owner".to_string(), Value::String(owner.into())),
        ]))
        .expect("payload"),
        quantization: VectorQuantization::None,
        storage_dtype: VectorStorageDtype::F32,
        intent,
        on_conflict_updates: Vec::new(),
    }
}

#[tokio::test]
async fn later_duplicate_preserves_every_source() {
    let engine = test_engine().await;
    let guard = engine.fts_state.admit_mutation().await.expect("admission");
    let result = execute(
        &engine,
        guard.permit(),
        "vectors",
        "embedding",
        VectorStatement::Write(vec![
            write("same", "allowed", VectorDirectWriteIntent::Insert),
            write("same", "allowed", VectorDirectWriteIntent::Insert),
        ]),
        DocumentWriteOptions::local("INSERT"),
    )
    .await;
    assert!(matches!(
        guard.finish(result),
        Err(LiteError::UniqueViolation { .. })
    ));
    assert!(engine.crdt.lock_or_recover().list_ids("vectors").is_empty());
    assert!(
        crate::engine::vector::durable::load_collection(
            &*engine.storage,
            &index_key("vectors", "embedding")
        )
        .await
        .expect("sources")
        .is_empty()
    );
    assert!(
        engine
            .vector_state
            .hnsw_indices
            .lock_or_recover()
            .is_empty()
    );
}

#[tokio::test]
async fn later_policy_rejection_discards_the_statement() {
    let engine = test_engine().await;
    let check = RlsWriteCheck::Predicate(
        zerompk::to_msgpack_vec(&vec![ScanFilter {
            field: "owner".into(),
            op: FilterOp::Eq,
            value: Value::String("allowed".into()),
            clauses: Vec::new(),
            expr: None,
        }])
        .expect("policy"),
    );
    let guard = engine.fts_state.admit_mutation().await.expect("admission");
    let result = execute(
        &engine,
        guard.permit(),
        "vectors",
        "embedding",
        VectorStatement::Write(vec![
            write("first", "allowed", VectorDirectWriteIntent::Insert),
            write("second", "denied", VectorDirectWriteIntent::Insert),
        ]),
        DocumentWriteOptions {
            write_check: &check,
            ..DocumentWriteOptions::local("INSERT")
        },
    )
    .await;
    assert!(matches!(
        guard.finish(result),
        Err(LiteError::AuthorizationDenied { .. })
    ));
    assert!(engine.crdt.lock_or_recover().list_ids("vectors").is_empty());
    assert!(
        engine
            .vector_state
            .hnsw_indices
            .lock_or_recover()
            .is_empty()
    );
}

#[tokio::test]
async fn returning_decode_error_discards_prepared_rows() {
    let engine = test_engine().await;
    let returning = ReturningSpec {
        columns: ReturningColumns::Named(vec![ReturningItem::Computed {
            expression: vec![0xc1],
            name: "invalid".into(),
        }]),
        precommit: None,
    };
    let guard = engine.fts_state.admit_mutation().await.expect("admission");
    let result = execute(
        &engine,
        guard.permit(),
        "vectors",
        "embedding",
        VectorStatement::Write(vec![write(
            "first",
            "allowed",
            VectorDirectWriteIntent::Insert,
        )]),
        DocumentWriteOptions {
            returning: Some(&returning),
            ..DocumentWriteOptions::local("INSERT")
        },
    )
    .await;
    assert!(matches!(
        guard.finish(result),
        Err(LiteError::Serialization { .. })
    ));
    assert!(engine.crdt.lock_or_recover().list_ids("vectors").is_empty());
    assert!(
        engine
            .vector_state
            .hnsw_indices
            .lock_or_recover()
            .is_empty()
    );
}

#[tokio::test]
async fn repeated_conflict_targets_read_private_postimages() {
    let engine = test_engine().await;
    let expression = nodedb_query::expr::SqlExpr::BinaryOp {
        left: Box::new(nodedb_query::expr::SqlExpr::Column("n".into())),
        op: nodedb_query::expr::types::BinaryOp::Add,
        right: Box::new(nodedb_query::expr::SqlExpr::Literal(Value::Integer(1))),
    };
    let mut initial = write("same", "allowed", VectorDirectWriteIntent::Upsert);
    initial.payload = zerompk::to_msgpack_vec(&HashMap::from([
        ("id".to_string(), Value::String("same".into())),
        ("n".into(), Value::Integer(1)),
    ]))
    .expect("payload");
    let mut repeated = write("same", "allowed", VectorDirectWriteIntent::Upsert);
    repeated
        .on_conflict_updates
        .push(("n".into(), UpdateValue::Expr(expression)));
    let guard = engine.fts_state.admit_mutation().await.expect("admission");
    let result = execute(
        &engine,
        guard.permit(),
        "vectors",
        "embedding",
        VectorStatement::Write(vec![initial, repeated]),
        DocumentWriteOptions::local("UPSERT"),
    )
    .await;
    let result = guard.finish(result).expect("statement");
    assert_eq!(result.rows_affected, 2);
    let row = engine
        .crdt
        .lock_or_recover()
        .read_document("vectors", "same")
        .expect("row");
    assert_eq!(
        crate::nodedb::convert::loro_value_to_value(&row)
            .expect("typed row")
            .get("n"),
        Some(&Value::Integer(2))
    );
    assert_eq!(
        engine
            .vector_state
            .hnsw_indices
            .lock_or_recover()
            .get(&index_key("vectors", "embedding"))
            .expect("graph")
            .live_count(),
        1
    );
}

#[tokio::test]
async fn later_assignment_error_preserves_existing_rows() {
    let engine = test_engine().await;
    let guard = engine.fts_state.admit_mutation().await.expect("admission");
    let seeded = execute(
        &engine,
        guard.permit(),
        "vectors",
        "embedding",
        VectorStatement::Write(vec![write(
            "existing",
            "original",
            VectorDirectWriteIntent::Insert,
        )]),
        DocumentWriteOptions::local("INSERT"),
    )
    .await;
    guard.finish(seeded).expect("seed");
    let before = crate::engine::vector::durable::load_collection(
        &*engine.storage,
        &index_key("vectors", "embedding"),
    )
    .await
    .expect("sources");
    let mut later = write("existing", "replacement", VectorDirectWriteIntent::Upsert);
    later
        .on_conflict_updates
        .push(("owner".into(), UpdateValue::Literal(vec![0xc1])));
    let guard = engine.fts_state.admit_mutation().await.expect("admission");
    let result = execute(
        &engine,
        guard.permit(),
        "vectors",
        "embedding",
        VectorStatement::Write(vec![
            write("first", "allowed", VectorDirectWriteIntent::Insert),
            later,
        ]),
        DocumentWriteOptions::local("INSERT"),
    )
    .await;
    assert!(guard.finish(result).is_err());
    assert_eq!(
        engine.crdt.lock_or_recover().list_ids("vectors"),
        vec!["existing"]
    );
    assert_eq!(
        crate::engine::vector::durable::load_collection(
            &*engine.storage,
            &index_key("vectors", "embedding")
        )
        .await
        .expect("sources"),
        before
    );
    let row = engine
        .crdt
        .lock_or_recover()
        .read_document("vectors", "existing")
        .expect("row");
    assert_eq!(
        crate::nodedb::convert::loro_value_to_value(&row)
            .expect("typed row")
            .get("owner"),
        Some(&Value::String("original".into()))
    );
}

#[tokio::test]
async fn declared_select_and_returning_share_typed_rows_and_column_order() {
    use crate::storage::engine::{StorageEngine, WriteOp};
    use nodedb_types::collection_config::{PartitionStrategy, PrimaryEngine, VectorPrimaryConfig};
    use nodedb_types::{DatabaseId, Namespace};
    let engine = test_engine().await;
    let fields = vec![
        ("owner".into(), "string".into()),
        ("id".into(), "int64".into()),
        ("embedding".into(), "vector".into()),
    ];
    let descriptor = nodedb_types::sync::wire::CollectionDescriptor {
        tenant_id: 0,
        database_id: DatabaseId::DEFAULT,
        name: "vectors".into(),
        collection_type: nodedb_types::collection::CollectionType::document(),
        bitemporal: false,
        crdt: false,
        fields: fields.clone(),
        primary: PrimaryEngine::Vector,
        vector_primary: Some(VectorPrimaryConfig {
            vector_field: "embedding".into(),
            dim: 2,
            ..Default::default()
        }),
        partition_strategy: PartitionStrategy::CollectionHomed,
        declared_primary_key: vec!["id".into()],
        descriptor_version: 1,
        added_columns: Vec::new(),
    };
    let metadata = crate::nodedb::CollectionMeta {
        name: "vectors".into(),
        collection_type: "document".into(),
        created_at_ms: 0,
        fields,
        config_json: None,
        descriptor_json: Some(sonic_rs::to_string(&descriptor).expect("descriptor")),
        bitemporal: false,
        crdt: false,
        descriptor_version: 1,
        type_guards: Vec::new(),
    };
    engine
        .storage
        .batch_write(&[WriteOp::Put {
            ns: Namespace::Meta,
            key: b"collection:vectors".to_vec(),
            value: sonic_rs::to_vec(&metadata).expect("metadata"),
        }])
        .await
        .expect("metadata write");
    let mut input = write("7", "allowed", VectorDirectWriteIntent::Insert);
    input.payload = zerompk::to_msgpack_vec(&HashMap::from([
        ("id".to_string(), Value::Integer(7)),
        ("owner".into(), Value::String("allowed".into())),
    ]))
    .expect("payload");
    let returning = ReturningSpec {
        columns: ReturningColumns::Star,
        precommit: None,
    };
    let guard = engine.fts_state.admit_mutation().await.expect("admission");
    let result = execute(
        &engine,
        guard.permit(),
        "vectors",
        "embedding",
        VectorStatement::Write(vec![input]),
        DocumentWriteOptions {
            returning: Some(&returning),
            ..DocumentWriteOptions::local("INSERT")
        },
    )
    .await;
    let result = guard.finish(result).expect("statement");
    let read = crate::query::document_ops::reads_vector_primary::read(&engine, "vectors", None)
        .await
        .expect("read")
        .expect("declared vector source");
    assert_eq!(result.columns, ["owner", "id", "embedding"]);
    assert_eq!(result.columns, read.columns);
    assert_eq!(result.rows, read.rows);
    assert_eq!(result.rows[0][1], Value::Integer(7));
    let guard = engine.fts_state.admit_mutation().await.expect("admission");
    let empty = execute(
        &engine,
        guard.permit(),
        "vectors",
        "embedding",
        VectorStatement::Write(Vec::new()),
        DocumentWriteOptions {
            returning: Some(&returning),
            ..DocumentWriteOptions::local("INSERT")
        },
    )
    .await;
    let empty = guard.finish(empty).expect("empty statement");
    assert_eq!(empty.columns, result.columns);
    assert!(empty.rows.is_empty());
}

#[tokio::test]
async fn single_row_statements_grow_the_live_graph_in_place() {
    let engine = test_engine().await;
    let key = index_key("vectors", "embedding");
    crate::engine::vector::REBUILDS.with(|count| count.set(0));
    for n in 0..16usize {
        let guard = engine.fts_state.admit_mutation().await.expect("admission");
        let result = execute(
            &engine,
            guard.permit(),
            "vectors",
            "embedding",
            VectorStatement::Write(vec![write(
                &format!("row{n}"),
                "owner",
                VectorDirectWriteIntent::Insert,
            )]),
            DocumentWriteOptions::local("INSERT"),
        )
        .await;
        guard.finish(result).expect("insert");
        let nodes = engine
            .vector_state
            .hnsw_indices
            .lock_or_recover()
            .get(&key)
            .map(|index| index.len());
        assert_eq!(nodes, Some(n + 1));
    }
    assert_eq!(
        crate::engine::vector::REBUILDS.with(std::cell::Cell::get),
        0,
        "a single-row statement applies to the live graph and never rebuilds it"
    );
}
