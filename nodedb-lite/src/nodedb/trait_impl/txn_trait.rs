// SPDX-License-Identifier: Apache-2.0

//! `NodeDbTransaction` implementation for `Transaction<'_, S>` and
//! `NodeDb::begin` delegation for `NodeDbLite<S>`.

use async_trait::async_trait;

use nodedb_client::NodeDbTransaction;
use nodedb_types::error::NodeDbResult;
use nodedb_types::result::QueryResult;
use nodedb_types::value::Value;

use crate::nodedb::NodeDbLite;
#[cfg(feature = "sql")]
use crate::nodedb::Transaction;
use crate::storage::engine::StorageEngine;

#[cfg(feature = "sql")]
#[cfg_attr(not(target_arch = "wasm32"), async_trait)]
#[cfg_attr(target_arch = "wasm32", async_trait(?Send))]
impl<S: StorageEngine> NodeDbTransaction for Transaction<'_, S> {
    async fn execute_sql(&mut self, query: &str, params: &[Value]) -> NodeDbResult<QueryResult> {
        Transaction::execute_sql(self, query, params).await
    }

    async fn commit(self: Box<Self>) -> NodeDbResult<()> {
        (*self).commit().await
    }

    async fn rollback(self: Box<Self>) -> NodeDbResult<()> {
        (*self).rollback().await
    }
}

impl<S: StorageEngine> NodeDbLite<S> {
    pub(super) async fn begin_impl<'a>(&'a self) -> NodeDbResult<Box<dyn NodeDbTransaction + 'a>> {
        #[cfg(feature = "sql")]
        {
            Ok(Box::new(NodeDbLite::begin(self)))
        }
        #[cfg(not(feature = "sql"))]
        {
            Err(crate::error::LiteError::EngineNotCompiled {
                engine: "sql",
                feature: "sql",
            }
            .into())
        }
    }
}

#[cfg(all(test, feature = "sql"))]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use nodedb_client::{NodeDb, RetryConfig, retry_tx};
    use nodedb_types::error::NodeDbError;
    use nodedb_types::value::Value;

    use crate::NodeDbLite;
    use crate::storage::pagedb_storage::PagedbStorageMem;

    async fn open_db() -> Arc<dyn NodeDb> {
        let storage = PagedbStorageMem::open_in_memory().await.unwrap();
        let db = NodeDbLite::open(storage).await.unwrap();
        db.execute_sql("CREATE COLLECTION items", &[])
            .await
            .unwrap();
        db
    }

    #[tokio::test]
    async fn dyn_nodedb_begin_commit_rollback_and_drop_rollback() {
        let db = open_db().await;

        // Commit path.
        let mut tx = db.begin().await.unwrap();
        tx.execute_sql(
            "INSERT INTO items (id, val) VALUES ($1, $2)",
            &[Value::String("a".into()), Value::Integer(1)],
        )
        .await
        .unwrap();
        tx.commit().await.unwrap();
        let rows = db.execute_sql("SELECT id FROM items", &[]).await.unwrap();
        assert_eq!(rows.rows.len(), 1);

        // Explicit rollback path.
        let mut tx = db.begin().await.unwrap();
        tx.execute_sql(
            "INSERT INTO items (id, val) VALUES ($1, $2)",
            &[Value::String("b".into()), Value::Integer(2)],
        )
        .await
        .unwrap();
        tx.rollback().await.unwrap();
        let rows = db.execute_sql("SELECT id FROM items", &[]).await.unwrap();
        assert_eq!(rows.rows.len(), 1);

        // Drop-without-commit rolls back automatically.
        {
            let mut tx = db.begin().await.unwrap();
            tx.execute_sql(
                "INSERT INTO items (id, val) VALUES ($1, $2)",
                &[Value::String("c".into()), Value::Integer(3)],
            )
            .await
            .unwrap();
        }
        let rows = db.execute_sql("SELECT id FROM items", &[]).await.unwrap();
        assert_eq!(rows.rows.len(), 1);
    }

    #[tokio::test]
    async fn retry_tx_retries_write_conflict_on_nodedb_lite() {
        let db = open_db().await;
        let attempts = Arc::new(AtomicUsize::new(0));
        let attempts_ref = Arc::clone(&attempts);
        let value = retry_tx(
            db.as_ref(),
            &RetryConfig {
                max_attempts: 4,
                ..RetryConfig::default()
            },
            move |tx| {
                let attempts_ref = Arc::clone(&attempts_ref);
                Box::pin(async move {
                    let n = attempts_ref.fetch_add(1, Ordering::SeqCst);
                    if n == 0 {
                        return Err(NodeDbError::from_wire(
                            nodedb_types::error::ErrorCode::WRITE_CONFLICT,
                            "simulated conflict",
                        ));
                    }
                    tx.execute_sql(
                        "INSERT INTO items (id, val) VALUES ($1, $2)",
                        &[Value::String("ok".into()), Value::Integer(42)],
                    )
                    .await?;
                    Ok(42_i64)
                })
            },
        )
        .await
        .unwrap();
        assert_eq!(value, 42);
        assert_eq!(attempts.load(Ordering::SeqCst), 2);
        let rows = db.execute_sql("SELECT id FROM items", &[]).await.unwrap();
        assert_eq!(rows.rows.len(), 1);
    }
}
