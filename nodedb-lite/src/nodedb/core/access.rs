// SPDX-License-Identifier: Apache-2.0

//! The write authority of an open database.

use nodedb_types::error::{NodeDbError, NodeDbResult};

use crate::error::LiteError;
use crate::storage::access::StoreAccess;
use crate::storage::engine::StorageEngine;

use super::types::NodeDbLite;

impl<S: StorageEngine> NodeDbLite<S> {
    /// The write authority of this database.
    ///
    /// [`StoreAccess::ReadOnly`] means the open wrote nothing and every
    /// write returns [`LiteError::ReadOnly`].
    pub fn access(&self) -> StoreAccess {
        if self.fts_state.commits.is_read_only() {
            StoreAccess::ReadOnly
        } else {
            StoreAccess::ReadWrite
        }
    }

    /// Refuse `operation` on a read-only database or inside a snapshot scope,
    /// before it changes memory or storage. For write paths that change
    /// in-memory state without the text mutation admission or a source commit.
    pub(crate) fn require_writable(&self, operation: &str) -> NodeDbResult<()> {
        if self.fts_state.commits.is_read_only() {
            return Err(NodeDbError::from(LiteError::ReadOnly {
                operation: operation.to_string(),
            }));
        }
        crate::storage::snapshot_scope::refuse_write_in_scope(operation).map_err(NodeDbError::from)
    }
}

#[cfg(test)]
mod tests {
    use nodedb_client::NodeDb;

    use super::*;
    use crate::storage::pinned_read::SharedPin;
    use crate::storage::snapshot_scope::with_snapshot_scope;
    use crate::{NodeDbLite, PagedbStorageMem};

    /// Every write statement and maintenance write inside a snapshot read refuses.
    #[tokio::test]
    async fn writes_inside_a_snapshot_read_are_refused() {
        let storage = PagedbStorageMem::open_in_memory().await.unwrap();
        let db = NodeDbLite::open(storage).await.unwrap();
        db.execute_sql(
            "CREATE COLLECTION raw (key TEXT PRIMARY KEY, value TEXT) WITH (engine='kv')",
            &[],
        )
        .await
        .unwrap();
        let pin = SharedPin::new(
            db.storage
                .begin_snapshot_read(&db.fts_state.commits.snapshots)
                .await
                .unwrap(),
        );

        for sql in [
            "CREATE COLLECTION other (key TEXT PRIMARY KEY, value TEXT) WITH (engine='kv')",
            "INSERT INTO raw (key, value) VALUES ('a', 'alpha')",
        ] {
            let refused =
                with_snapshot_scope(SharedPin::clone(&pin), db.execute_sql(sql, &[])).await;
            let error = refused.err().map(|e| e.to_string()).unwrap_or_default();
            assert!(error.contains("snapshot"), "{sql}: {error}");
        }
        let compacted = with_snapshot_scope(SharedPin::clone(&pin), db.compact()).await;
        let error = compacted.err().map(|e| e.to_string()).unwrap_or_default();
        assert!(error.contains("snapshot"), "compact: {error}");

        db.execute_sql("INSERT INTO raw (key, value) VALUES ('a', 'alpha')", &[])
            .await
            .unwrap();
    }
}
