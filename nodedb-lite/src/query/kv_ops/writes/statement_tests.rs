// SPDX-License-Identifier: Apache-2.0
use super::*;
use crate::query::engine::test_engine;
use nodedb_physical::physical_plan::document::{ReturningColumns, ReturningItem, ReturningSpec};

fn columns() -> ReturningSpec {
    ReturningSpec {
        columns: ReturningColumns::Named(vec![ReturningItem::Column {
            name: "value".into(),
            alias: None,
        }]),
        precommit: None,
    }
}

#[tokio::test]
async fn repeated_puts_return_each_actual_image_and_store_the_last_image() {
    let engine = test_engine().await;
    let returning = columns();
    let result = insert(
        &engine,
        "kv",
        &[
            (b"a".to_vec(), b"first".to_vec()),
            (b"a".to_vec(), b"second".to_vec()),
        ],
        &[],
        &KvBatchIntent::Put,
        DocumentWriteOptions {
            returning: Some(&returning),
            ..DocumentWriteOptions::local("UPSERT")
        },
    )
    .await
    .expect("statement");
    assert_eq!(result.rows_affected, 2);
    assert_eq!(
        result.rows,
        [
            vec![Value::String("first".into())],
            vec![Value::String("second".into())]
        ]
    );
    assert_eq!(
        live(&engine, &kv_key("kv", b"a"))
            .await
            .expect("read")
            .expect("stored")
            .1,
        b"second"
    );
}

#[tokio::test]
async fn a_late_duplicate_keeps_every_candidate_private() {
    let engine = test_engine().await;
    let error = insert(
        &engine,
        "kv",
        &[
            (b"a".to_vec(), b"first".to_vec()),
            (b"a".to_vec(), b"second".to_vec()),
        ],
        &[],
        &KvBatchIntent::Insert,
        DocumentWriteOptions::local("INSERT"),
    )
    .await
    .expect_err("duplicate");
    assert!(matches!(error, LiteError::BadRequest { .. }));
    assert!(
        live(&engine, &kv_key("kv", b"a"))
            .await
            .expect("read")
            .is_none()
    );
}

#[tokio::test]
async fn returning_decode_errors_keep_every_candidate_private() {
    let engine = test_engine().await;
    let returning = ReturningSpec {
        columns: ReturningColumns::Named(vec![ReturningItem::Computed {
            expression: vec![0xc1],
            name: "computed".into(),
        }]),
        precommit: None,
    };
    let error = insert(
        &engine,
        "kv",
        &[
            (b"a".to_vec(), b"first".to_vec()),
            (b"b".to_vec(), b"second".to_vec()),
        ],
        &[],
        &KvBatchIntent::Put,
        DocumentWriteOptions {
            returning: Some(&returning),
            ..DocumentWriteOptions::local("UPSERT")
        },
    )
    .await
    .expect_err("expression");
    assert!(matches!(error, LiteError::Serialization { .. }));
    for key in [b"a", b"b"] {
        assert!(
            live(&engine, &kv_key("kv", key))
                .await
                .expect("read")
                .is_none()
        );
    }
}

#[tokio::test]
async fn skipped_conflicts_return_no_fabricated_image() {
    let engine = test_engine().await;
    let returning = columns();
    let result = insert(
        &engine,
        "kv",
        &[
            (b"a".to_vec(), b"first".to_vec()),
            (b"a".to_vec(), b"second".to_vec()),
        ],
        &[],
        &KvBatchIntent::InsertIfAbsent,
        DocumentWriteOptions {
            returning: Some(&returning),
            ..DocumentWriteOptions::local("INSERT")
        },
    )
    .await
    .expect("statement");
    assert_eq!(result.rows_affected, 1);
    assert_eq!(result.rows, [vec![Value::String("first".into())]]);
}

#[tokio::test]
async fn delete_returns_prior_images_and_read_policy_preserves_affected_count() {
    use nodedb_query::scan_filter::{FilterOp, ScanFilter};
    let engine = test_engine().await;
    insert(
        &engine,
        "kv",
        &[
            (b"a".to_vec(), b"first".to_vec()),
            (b"b".to_vec(), b"second".to_vec()),
        ],
        &[],
        &KvBatchIntent::Put,
        DocumentWriteOptions::local("UPSERT"),
    )
    .await
    .expect("seed");
    let returning = columns();
    let filters = zerompk::to_msgpack_vec(&vec![ScanFilter {
        field: "key".into(),
        op: FilterOp::Eq,
        value: Value::String("b".into()),
        clauses: Vec::new(),
        expr: None,
    }])
    .expect("read policy");
    let result = modify(
        &engine,
        "kv",
        Targets::Keys(vec![b"a".to_vec(), b"missing".to_vec(), b"b".to_vec()]),
        None,
        true,
        DocumentWriteOptions {
            returning: Some(&returning),
            read_filters: &filters,
            ..DocumentWriteOptions::local("DELETE")
        },
    )
    .await
    .expect("delete");
    assert_eq!(result.rows_affected, 2);
    assert_eq!(result.rows, [vec![Value::String("second".into())]]);
}

#[tokio::test]
async fn an_uninjected_write_policy_rejects_an_empty_statement() {
    let engine = test_engine().await;
    let error = insert(
        &engine,
        "kv",
        &[],
        &[],
        &KvBatchIntent::Put,
        DocumentWriteOptions {
            write_check: &nodedb_types::RlsWriteCheck::PendingInjection,
            ..DocumentWriteOptions::local("UPSERT")
        },
    )
    .await
    .expect_err("injection required");
    assert!(matches!(error, LiteError::AuthorizationDenied { .. }));
}
