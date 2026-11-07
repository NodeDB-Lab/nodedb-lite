// SPDX-License-Identifier: Apache-2.0

//! The version purge of `NodeDbLite::flush`.
//!
//! Each columnar collection flushes its memtable when it reached its
//! threshold, purges every row version below its horizon, compacts the
//! segments the purge thinned, and persists its state when it changed. A
//! collection that is not bitemporal purges at the current ordinal. A
//! bitemporal one keeps its whole history: Lite has no audit window on a
//! columnar collection, and Origin keeps all history without one.
//!
//! Lite's vector indexes and R-trees keep no row versions, so they have no
//! history to purge.

use nodedb_types::error::{NodeDbError, NodeDbResult};

use crate::storage::engine::StorageEngine;

use super::super::types::NodeDbLite;

impl<S: StorageEngine> NodeDbLite<S> {
    /// Run one maintenance pass over every columnar collection.
    pub(super) async fn maintain_columnar(&self) -> NodeDbResult<()> {
        for name in self.columnar.collection_names() {
            let outcome = self
                .columnar
                .maintain(&name)
                .await
                .map_err(NodeDbError::from)?;
            if outcome.purged > 0 || outcome.compacted > 0 {
                tracing::debug!(
                    collection = %name,
                    flushed = outcome.flushed,
                    purged = outcome.purged,
                    compacted = outcome.compacted,
                    "columnar version purge"
                );
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use nodedb_client::NodeDb;
    use nodedb_types::value::Value;

    use crate::{LiteConfig, NodeDbLite, PagedbStorageMem};

    /// Repeated overwrites of one key leave history the flush purges, so
    /// the stored rows stay bounded on a collection that is not bitemporal.
    #[tokio::test]
    async fn flush_purges_overwritten_versions() {
        let storage = PagedbStorageMem::open_in_memory().await.expect("storage");
        let db = NodeDbLite::open_with_config(
            storage,
            LiteConfig {
                auto_flush_ms: 0,
                sync_enabled: false,
                ..LiteConfig::default()
            },
        )
        .await
        .expect("open");
        db.execute_sql(
            "CREATE COLLECTION gauges (id BIGINT NOT NULL PRIMARY KEY, v BIGINT) \
             WITH storage = 'columnar'",
            &[],
        )
        .await
        .expect("create");

        let columnar = db.columnar_engine();
        for round in 0..5i64 {
            for v in 0..200i64 {
                db.columnar_insert("gauges", &[Value::Integer(1), Value::Integer(v)])
                    .await
                    .expect("insert");
            }
            columnar.flush_collection("gauges").await.expect("segment");
            db.flush().await.expect("flush");
            assert!(
                columnar.row_count("gauges") <= 1,
                "round {round}: the purge keeps only the current version, held {}",
                columnar.row_count("gauges")
            );
        }
        let rows = columnar.list_rows("gauges").await.expect("rows");
        assert_eq!(rows, vec![vec![Value::Integer(1), Value::Integer(199)]]);
    }
}
