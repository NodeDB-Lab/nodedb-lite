// SPDX-License-Identifier: Apache-2.0

//! A columnar delete queues its sync entry with the commit that ends the row.
//!
//! Inside a block the entry queues at COMMIT only. A ROLLBACK queues none,
//! and a rolled-back savepoint drops the deletes it staged. A DROP removes
//! every entry the collection queued.

use std::sync::Arc;

use nodedb_client::NodeDb;
use nodedb_types::columnar::{ColumnDef, ColumnType, ColumnarProfile, ColumnarSchema};
use nodedb_types::value::Value;

use crate::sync::outbound::{PendingColumnarDeleteOp, PendingColumnarEntry};
use crate::{LiteConfig, NodeDbLite, PagedbStorageMem};

const TABLE: &str = "readings";

async fn open_synced() -> Arc<NodeDbLite<PagedbStorageMem>> {
    let storage = PagedbStorageMem::open_in_memory().await.expect("storage");
    let db = NodeDbLite::open_with_config(
        storage,
        LiteConfig {
            auto_flush_ms: 0,
            sync_enabled: true,
            ..LiteConfig::default()
        },
    )
    .await
    .expect("open");
    let schema = ColumnarSchema::new(vec![
        ColumnDef::required("id", ColumnType::Int64).with_primary_key(),
        ColumnDef::nullable("v", ColumnType::Int64),
    ])
    .expect("schema");
    db.columnar
        .create_collection(TABLE, schema, ColumnarProfile::Plain, false)
        .await
        .expect("create");
    db
}

async fn queued(db: &NodeDbLite<PagedbStorageMem>) -> Vec<PendingColumnarEntry> {
    db.columnar_outbound
        .as_ref()
        .expect("columnar queue")
        .drain_batch(100)
        .await
        .expect("drain")
        .into_iter()
        .map(|(_, entry)| entry)
        .collect()
}

/// Seed rows 1 and 2, which queue two insert entries.
async fn seed(db: &NodeDbLite<PagedbStorageMem>) {
    db.execute_sql(
        &format!("INSERT INTO {TABLE} (id, v) VALUES (1, 10), (2, 20)"),
        &[],
    )
    .await
    .expect("seed");
    assert_eq!(queued(db).await.len(), 2);
}

fn is_delete_of(entry: &PendingColumnarEntry, key: i64) -> bool {
    matches!(
        entry,
        PendingColumnarEntry::Delete(delete)
            if delete.op == PendingColumnarDeleteOp::Keys(vec![Value::Integer(key)])
    )
}

#[tokio::test]
async fn a_block_delete_queues_its_entry_at_commit_only() {
    let db = open_synced().await;
    seed(&db).await;
    let mut session = db.session();
    session.execute_sql("BEGIN", &[]).await.expect("begin");
    session
        .execute_sql(&format!("DELETE FROM {TABLE} WHERE id = 1"), &[])
        .await
        .expect("delete");
    assert_eq!(queued(&db).await.len(), 2, "no entry before COMMIT");
    session.execute_sql("COMMIT", &[]).await.expect("commit");
    let entries = queued(&db).await;
    assert_eq!(entries.len(), 3);
    assert!(is_delete_of(&entries[2], 1), "{:?}", entries[2]);
}

#[tokio::test]
async fn a_rolled_back_block_queues_no_delete() {
    let db = open_synced().await;
    seed(&db).await;
    let mut session = db.session();
    session.execute_sql("BEGIN", &[]).await.expect("begin");
    session
        .execute_sql(&format!("DELETE FROM {TABLE} WHERE id = 1"), &[])
        .await
        .expect("delete");
    session
        .execute_sql("ROLLBACK", &[])
        .await
        .expect("rollback");
    assert_eq!(queued(&db).await.len(), 2);
    assert_eq!(db.columnar.live_row_count(TABLE).expect("count"), 2);
}

#[tokio::test]
async fn a_rolled_back_savepoint_drops_its_delete() {
    let db = open_synced().await;
    seed(&db).await;
    let mut session = db.session();
    session.execute_sql("BEGIN", &[]).await.expect("begin");
    session
        .execute_sql(&format!("DELETE FROM {TABLE} WHERE id = 2"), &[])
        .await
        .expect("kept delete");
    session
        .execute_sql("SAVEPOINT s", &[])
        .await
        .expect("savepoint");
    session
        .execute_sql(&format!("DELETE FROM {TABLE} WHERE id = 1"), &[])
        .await
        .expect("dropped delete");
    session
        .execute_sql("ROLLBACK TO SAVEPOINT s", &[])
        .await
        .expect("rollback to savepoint");
    session.execute_sql("COMMIT", &[]).await.expect("commit");
    let entries = queued(&db).await;
    assert_eq!(entries.len(), 3);
    assert!(is_delete_of(&entries[2], 2), "{:?}", entries[2]);
    assert_eq!(db.columnar.live_row_count(TABLE).expect("count"), 1);
}

#[tokio::test]
async fn a_drop_removes_the_queued_entries_of_the_collection() {
    let db = open_synced().await;
    seed(&db).await;
    db.execute_sql(&format!("DROP COLLECTION {TABLE}"), &[])
        .await
        .expect("drop");
    assert!(queued(&db).await.is_empty());
    assert_eq!(
        db.columnar_outbound
            .as_ref()
            .expect("columnar queue")
            .len()
            .await
            .expect("count"),
        0
    );
}
