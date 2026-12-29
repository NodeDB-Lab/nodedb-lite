// SPDX-License-Identifier: Apache-2.0

//! Public repeatable read-snapshot API (`ReadSnapshot`) on [`NodeDbLite`].
//!
//! A [`ReadSnapshot`] pins one committed database state ([`SnapshotCut`]) across
//! every engine and query API. While open, reads see that commit regardless of
//! later writes, flushes, or compactions. Dropping the [`ReadSnapshot`]
//! releases the reader pin and lets retained history purge and storage compact.
//!
//! Reads fail with [`nodedb_types::error::ErrorCode::WRITE_CONFLICT`] (SQLSTATE
//! `40001`) when:
//! - A structural change (such as `DROP COLLECTION`, `ALTER`, or index DDL) on a
//!   read collection raises [`crate::LiteError::SnapshotInvalidated`].
//! - The pin expires or hits [`crate::SnapshotLimits`] (`max_open`, `max_age_ms`,
//!   `max_retained_bytes`, or `compaction_starvation`), raising
//!   [`crate::LiteError::SnapshotExpired`].

use std::collections::{HashMap, HashSet};
use std::future::Future;

#[cfg(feature = "array")]
use nodedb_array::query::slice::DimRange;
#[cfg(feature = "array")]
use nodedb_array::tile::cell_payload::CellPayload;
#[cfg(feature = "array")]
use nodedb_array::types::coord::value::CoordValue;
use nodedb_client::{NodeDb, NodeDbGraph};
use nodedb_types::document::Document;
use nodedb_types::error::NodeDbResult;
use nodedb_types::filter::{EdgeFilter, MetadataFilter};
use nodedb_types::graph::{Direction, GraphStats};
use nodedb_types::id::NodeId;
use nodedb_types::result::{QueryResult, SearchResult, SubGraph};
use nodedb_types::text_search::TextSearchParams;
use nodedb_types::value::Value;

use super::core::NodeDbLite;
#[cfg(all(feature = "vector", feature = "fts", feature = "graph"))]
use super::graph_rag::{GraphRagParams, HybridSearchParams};
use crate::storage::engine::StorageEngine;
use crate::storage::pinned_read::{SharedPin, SnapshotCut};
use crate::storage::snapshot_scope::with_snapshot_scope;

/// Repeatable point-in-time read view over a single committed database state.
///
/// Created via [`NodeDbLite::read_snapshot`]. Reads executed on this handle
/// run in a pinned snapshot scope covering all engines, returning consistent
/// results even as concurrent writes commit. Dropping this value unpins the
/// commit and releases the retained version horizon.
///
/// Structural DDL on a queried collection or exceeding [`crate::SnapshotLimits`]
/// invalidates or expires the snapshot. Subsequent reads return
/// [`nodedb_types::error::ErrorCode::WRITE_CONFLICT`] (`40001`). Re-capture a
/// fresh [`ReadSnapshot`] and retry.
///
/// ```no_run
/// use nodedb_lite::{NodeDbLite, PagedbStorageMem};
///
/// # async fn example() -> Result<(), nodedb_types::error::NodeDbError> {
/// let storage = PagedbStorageMem::open_in_memory().await?;
/// let db = NodeDbLite::open(storage).await?;
/// let snap = db.read_snapshot().await?;
/// let _commit = snap.commit_id();
/// let _rows = snap.execute_sql("SELECT 1", &[]).await?;
/// # Ok(())
/// # }
/// ```
pub struct ReadSnapshot<'db, S: StorageEngine> {
    db: &'db NodeDbLite<S>,
    pin: SharedPin,
}

impl<S: StorageEngine> NodeDbLite<S> {
    /// Capture a repeatable point-in-time [`ReadSnapshot`] at the latest commit.
    ///
    /// Returns an error if the store is unreadable. While the returned
    /// [`ReadSnapshot`] lives, its cut stays isolated from concurrent commits,
    /// flushes, and compactions unless a structural change or
    /// [`crate::SnapshotLimits`] invalidates or expires the pin.
    pub async fn read_snapshot(&self) -> NodeDbResult<ReadSnapshot<'_, S>> {
        self.fts_state.commits.check_readable()?;
        let pin = SharedPin::new(
            self.storage
                .begin_snapshot_read(&self.fts_state.commits.snapshots)
                .await?,
        );
        Ok(ReadSnapshot { db: self, pin })
    }
}

impl<S: StorageEngine> ReadSnapshot<'_, S> {
    /// Return the [`SnapshotCut`] metadata pinned by this snapshot.
    pub fn cut(&self) -> &SnapshotCut {
        self.pin.cut()
    }

    /// Return the committed storage commit id pinned by this snapshot.
    pub fn commit_id(&self) -> u64 {
        self.pin.commit().value()
    }

    async fn scoped<F, T>(&self, read: F) -> NodeDbResult<T>
    where
        F: Future<Output = NodeDbResult<T>>,
    {
        self.pin.check_active()?;
        self.db.fts_state.commits.check_readable()?;
        with_snapshot_scope(SharedPin::clone(&self.pin), read).await
    }

    /// Execute a read-only SQL statement against this snapshot cut.
    ///
    /// Mutating SQL statements fail without changing database state.
    pub async fn execute_sql(&self, query: &str, params: &[Value]) -> NodeDbResult<QueryResult> {
        self.scoped(self.db.execute_sql(query, params)).await
    }

    /// Read a document by id from `collection` at this snapshot cut.
    pub async fn document_get(&self, collection: &str, id: &str) -> NodeDbResult<Option<Document>> {
        self.scoped(self.db.document_get(collection, id)).await
    }

    /// Read a bitemporal document as of `as_of_ms` and optional `valid_time_ms` at this snapshot cut.
    pub async fn document_get_as_of(
        &self,
        collection: &str,
        id: &str,
        as_of_ms: Option<i64>,
        valid_time_ms: Option<i64>,
    ) -> NodeDbResult<Option<Document>> {
        self.scoped(
            self.db
                .document_get_as_of(collection, id, as_of_ms, valid_time_ms),
        )
        .await
    }

    /// Read a key-value entry from `collection` at this snapshot cut.
    pub async fn kv_get(&self, collection: &str, key: &str) -> NodeDbResult<Option<Vec<u8>>> {
        self.scoped(self.db.kv_get(collection, key)).await
    }

    /// Search the base vector index of `collection` at this snapshot cut.
    pub async fn vector_search(
        &self,
        collection: &str,
        query: &[f32],
        k: usize,
        filter: Option<&MetadataFilter>,
        allowed_ids: Option<&HashSet<String>>,
    ) -> NodeDbResult<Vec<SearchResult>> {
        self.scoped(
            self.db
                .vector_search(collection, query, k, filter, allowed_ids),
        )
        .await
    }

    /// Search a named vector index `field_name` in `collection` at this snapshot cut.
    pub async fn vector_search_field(
        &self,
        collection: &str,
        field_name: &str,
        query: &[f32],
        k: usize,
        filter: Option<&MetadataFilter>,
    ) -> NodeDbResult<Vec<SearchResult>> {
        self.scoped(
            self.db
                .vector_search_field(collection, field_name, query, k, filter),
        )
        .await
    }

    /// Run a BM25 full-text search on `field` of `collection` at this snapshot cut.
    pub async fn text_search(
        &self,
        collection: &str,
        field: &str,
        query: &str,
        top_k: usize,
        params: TextSearchParams,
        allowed_ids: Option<&HashSet<String>>,
    ) -> NodeDbResult<Vec<SearchResult>> {
        self.scoped(
            self.db
                .text_search(collection, field, query, top_k, params, allowed_ids),
        )
        .await
    }

    /// Traverse the CSR graph of `collection` from `start` at this snapshot cut.
    pub async fn graph_traverse(
        &self,
        collection: &str,
        start: &NodeId,
        depth: u8,
        direction: Direction,
        edge_filter: Option<&EdgeFilter>,
    ) -> NodeDbResult<SubGraph> {
        self.scoped(
            self.db
                .graph_traverse(collection, start, depth, direction, edge_filter),
        )
        .await
    }

    /// Read aggregated graph statistics at this snapshot cut.
    pub async fn graph_stats(
        &self,
        collection: Option<&str>,
        as_of: Option<i64>,
    ) -> NodeDbResult<Vec<GraphStats>> {
        self.scoped(self.db.graph_stats(collection, as_of)).await
    }

    /// Compute PageRank over the CSR graph of `collection` at this snapshot cut.
    pub async fn graph_pagerank(
        &self,
        collection: &str,
        personalization: Option<HashMap<String, f64>>,
        damping: Option<f64>,
        max_iterations: Option<u32>,
    ) -> NodeDbResult<Vec<(String, f64)>> {
        self.scoped(
            self.db
                .graph_pagerank(collection, personalization, damping, max_iterations),
        )
        .await
    }

    /// Find the shortest outgoing path in `collection` at this snapshot cut.
    pub async fn graph_shortest_path(
        &self,
        collection: &str,
        from: &NodeId,
        to: &NodeId,
        max_depth: u8,
        edge_filter: Option<&EdgeFilter>,
    ) -> NodeDbResult<Option<Vec<NodeId>>> {
        self.scoped(
            self.db
                .graph_shortest_path(collection, from, to, max_depth, edge_filter),
        )
        .await
    }

    /// Fuse vector similarity and BM25 text search via RRF at this snapshot cut.
    #[cfg(all(feature = "vector", feature = "fts", feature = "graph"))]
    pub async fn hybrid_search(
        &self,
        params: &HybridSearchParams<'_>,
    ) -> NodeDbResult<Vec<SearchResult>> {
        self.scoped(self.db.hybrid_search(params)).await
    }

    /// Fuse vector retrieval and bounded CSR graph expansion at this snapshot cut.
    #[cfg(all(feature = "vector", feature = "fts", feature = "graph"))]
    pub async fn graph_rag_search(
        &self,
        params: &GraphRagParams<'_>,
    ) -> NodeDbResult<Vec<SearchResult>> {
        self.scoped(self.db.graph_rag_search(params)).await
    }

    /// Slice live array cells inside `ranges` at this snapshot cut.
    #[cfg(feature = "array")]
    pub async fn array_slice(
        &self,
        name: &str,
        ranges: Vec<Option<DimRange>>,
        as_of_system_ms: Option<i64>,
    ) -> NodeDbResult<Vec<CellPayload>> {
        self.scoped(self.db.array_slice(name, ranges, as_of_system_ms))
            .await
    }

    /// Read one array coordinate payload at this snapshot cut.
    #[cfg(feature = "array")]
    pub async fn array_read_coord(
        &self,
        name: &str,
        coord: &[CoordValue],
        as_of_system_ms: Option<i64>,
    ) -> NodeDbResult<Option<CellPayload>> {
        self.scoped(self.db.array_read_coord(name, coord, as_of_system_ms))
            .await
    }
}

#[cfg(test)]
mod tests {
    use nodedb_client::NodeDb;
    use nodedb_types::error::ErrorCode;
    use nodedb_types::value::Value;

    use crate::{LiteConfig, NodeDbLite, PagedbStorageMem, SnapshotLimits};

    #[tokio::test]
    async fn read_snapshot_exposes_cut_and_rejects_sql_writes() {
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
        .expect("open db");
        db.execute_sql("CREATE COLLECTION items", &[])
            .await
            .expect("create");
        db.execute_sql("INSERT INTO items (id, v) VALUES ('a', 1)", &[])
            .await
            .expect("insert a");

        let snap = db.read_snapshot().await.expect("read_snapshot");
        assert!(snap.commit_id() > 0);
        assert_eq!(snap.cut().commit.value(), snap.commit_id());

        db.execute_sql("INSERT INTO items (id, v) VALUES ('b', 2)", &[])
            .await
            .expect("insert b");

        let rows = snap
            .execute_sql("SELECT id FROM items ORDER BY id", &[])
            .await
            .expect("select inside snapshot");
        assert_eq!(rows.rows, vec![vec![Value::String("a".into())]]);

        assert!(
            snap.execute_sql("INSERT INTO items (id, v) VALUES ('c', 3)", &[])
                .await
                .is_err()
        );
        assert!(
            snap.execute_sql("CREATE COLLECTION extra", &[])
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn read_snapshot_max_open_expiration_returns_write_conflict() {
        let storage = PagedbStorageMem::open_in_memory().await.expect("storage");
        let db = NodeDbLite::open_with_config(
            storage,
            LiteConfig {
                auto_flush_ms: 0,
                sync_enabled: false,
                snapshot_limits: SnapshotLimits {
                    max_open: 1,
                    ..SnapshotLimits::default()
                },
                ..LiteConfig::default()
            },
        )
        .await
        .expect("open db");
        db.execute_sql("CREATE COLLECTION docs", &[])
            .await
            .expect("create");

        let first = db.read_snapshot().await.expect("first snapshot");
        let second = db.read_snapshot().await.expect("second snapshot");

        let err = first
            .execute_sql("SELECT id FROM docs", &[])
            .await
            .expect_err("evicted snapshot must fail");
        assert_eq!(err.code(), ErrorCode::WRITE_CONFLICT);
        assert!(second.execute_sql("SELECT id FROM docs", &[]).await.is_ok());
    }
}
