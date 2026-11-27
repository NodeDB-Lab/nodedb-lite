// SPDX-License-Identifier: Apache-2.0
//! Columnar source and derived state resolve through the same receipt.

use super::commit_prepared_columnar;
use crate::engine::columnar::store::PreparedColumnarMutation;
use crate::engine::fts::ordinal_admission::SystemStamp;
use crate::nodedb::LockExt;
use crate::sync::outbound::durable_queue::test_storage::{InterruptedStorage, Interruption};
use crate::{LiteConfig, NodeDbLite};
use nodedb_client::NodeDb;
use nodedb_types::{SparseVector, Value};
use std::sync::Arc;

async fn open() -> Arc<NodeDbLite<InterruptedStorage>> {
    let db = NodeDbLite::open_with_config(
        InterruptedStorage::new().await,
        LiteConfig {
            auto_flush_ms: 0,
            sync_enabled: false,
            ..LiteConfig::default()
        },
    )
    .await
    .unwrap();
    db.execute_sql("CREATE COLLECTION native_rows (id BIGINT NOT NULL PRIMARY KEY, body TEXT, terms TEXT) WITH storage = 'columnar'", &[])
        .await.unwrap();
    db
}

async fn candidate(
    db: &NodeDbLite<InterruptedStorage>,
) -> (PreparedColumnarMutation, Vec<Vec<Value>>, String) {
    let mut prepared = db.columnar.prepare_mutation("native_rows").await.unwrap();
    let rows = prepared
        .insert_rows(
            "native_rows",
            vec![vec![
                Value::Integer(1),
                Value::String("freshword".into()),
                Value::String("{9: 2}".into()),
            ]],
            true,
            false,
            SystemStamp::At(100),
        )
        .unwrap();
    let id = prepared
        .storage_id_for_row("native_rows", &rows[0])
        .unwrap();
    (prepared, rows, id)
}

fn derived_hits(db: &NodeDbLite<InterruptedStorage>) -> (Vec<String>, Vec<String>) {
    let text = db
        .fts_state
        .manager
        .lock_or_recover()
        .search("native_rows", "body", "freshword", 10, &Default::default())
        .unwrap()
        .into_iter()
        .map(|hit| hit.doc_id)
        .collect();
    let sparse = db
        .sparse_state
        .manager
        .lock_or_recover()
        .search(
            "native_rows",
            "terms",
            &SparseVector::from_entries(vec![(9, 1.0)]).unwrap(),
            10,
        )
        .into_iter()
        .map(|hit| hit.doc_id)
        .collect();
    (text, sparse)
}

#[tokio::test]
async fn expected_receipt_publishes_columnar_text_and_sparse_together() {
    let db = open().await;
    let guard = db.fts_state.admit_mutation().await.unwrap();
    let (prepared, rows, id) = candidate(&db).await;
    db.storage().interrupt(Interruption::Committed);
    let result = commit_prepared_columnar(
        &db.query_engine,
        guard.permit(),
        "native_rows",
        prepared,
        &rows,
        &[],
    )
    .await;
    guard.finish(result).unwrap();
    assert_eq!(
        db.columnar
            .get_by_storage_id("native_rows", &id)
            .await
            .unwrap(),
        Some(rows[0].clone())
    );
    assert_eq!(derived_hits(&db), (vec![id.clone()], vec![id.clone()]));
    db.crdt
        .lock_or_recover()
        .upsert(
            "native_rows",
            &id,
            &[("body", loro::LoroValue::from("foreignbody"))],
        )
        .unwrap();
    let hits = db
        .text_search(
            "native_rows",
            "body",
            "freshword",
            10,
            Default::default(),
            None,
        )
        .await
        .unwrap();
    assert_eq!(hits[0].id, "1");
    assert_eq!(hits[0].metadata["body"], Value::String("freshword".into()));
    assert!(db.fts_state.commits.read_witness().is_ok());
    db.shutdown().await;
}

#[tokio::test]
async fn prior_receipt_keeps_columnar_text_and_sparse_absent() {
    let db = open().await;
    let guard = db.fts_state.admit_mutation().await.unwrap();
    let (prepared, rows, id) = candidate(&db).await;
    db.storage().interrupt(Interruption::Absent);
    let result = commit_prepared_columnar(
        &db.query_engine,
        guard.permit(),
        "native_rows",
        prepared,
        &rows,
        &[],
    )
    .await;
    assert!(guard.finish(result).is_err());
    assert!(
        db.columnar
            .get_by_storage_id("native_rows", &id)
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(derived_hits(&db), (vec![], vec![]));
    assert!(db.fts_state.commits.read_witness().is_ok());
    db.shutdown().await;
}

#[tokio::test]
async fn cancelled_columnar_caller_retains_lease_until_derived_publication() {
    let db = open().await;
    let guard = db.fts_state.admit_mutation().await.unwrap();
    let (prepared, rows, id) = candidate(&db).await;
    let commits = Arc::clone(&db.fts_state.commits);
    db.storage().interrupt(Interruption::Pause);
    let owner = Arc::clone(&db);
    let task = tokio::spawn(async move {
        let result = commit_prepared_columnar(
            &owner.query_engine,
            guard.permit(),
            "native_rows",
            prepared,
            &rows,
            &[],
        )
        .await;
        guard.finish(result)
    });
    db.storage().entered.notified().await;
    task.abort();
    assert!(matches!(
        commits.read_witness(),
        Err(crate::error::LiteError::RetryableRefusal { .. })
    ));
    assert_eq!(derived_hits(&db), (vec![], vec![]));
    db.storage().resume.notify_one();
    tokio::time::timeout(std::time::Duration::from_secs(2), async {
        while commits.read_witness().is_err() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert!(
        db.columnar
            .get_by_storage_id("native_rows", &id)
            .await
            .unwrap()
            .is_some()
    );
    assert_eq!(derived_hits(&db), (vec![id.clone()], vec![id]));
    assert!(commits.read_witness().is_ok());
    db.shutdown().await;
}
