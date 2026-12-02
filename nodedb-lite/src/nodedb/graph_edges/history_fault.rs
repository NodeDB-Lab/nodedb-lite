// SPDX-License-Identifier: Apache-2.0

//! Storage that fails edge history and node label batches on demand, for
//! edge unit tests.
//!
//! It mirrors `HistoryFaultStorage` in `tests/graph_edge_unit.rs`. An
//! integration test cannot reach the SQL edge handlers, and a unit test
//! cannot import from `tests/`, so each side keeps one copy.

use std::sync::atomic::{AtomicBool, Ordering};

use async_trait::async_trait;
use nodedb_types::Namespace;

use crate::error::LiteError;
use crate::storage::engine::{KvPair, StorageEngine, WriteOp};
use crate::storage::pagedb_storage::PagedbStorageMem;

/// In-memory storage that refuses the next batch write touching edge
/// history once `fail_next_history` is set, and the next batch write
/// touching `Namespace::Graph` once `fail_next_graph` is set.
///
/// A history batch yields once before it completes, so another task runs
/// while a unit waits on its history write.
pub(crate) struct HistoryFaultStorage {
    inner: PagedbStorageMem,
    pub(crate) fail_next_history: AtomicBool,
    pub(crate) fail_next_graph: AtomicBool,
    pub(crate) pause_next_history: AtomicBool,
    pub(crate) history_entered: tokio::sync::Notify,
    pub(crate) history_release: tokio::sync::Notify,
}

impl HistoryFaultStorage {
    pub(crate) async fn open() -> Self {
        Self {
            inner: PagedbStorageMem::open_in_memory()
                .await
                .expect("in-memory pagedb"),
            fail_next_history: AtomicBool::new(false),
            fail_next_graph: AtomicBool::new(false),
            pause_next_history: AtomicBool::new(false),
            history_entered: tokio::sync::Notify::new(),
            history_release: tokio::sync::Notify::new(),
        }
    }
}

#[async_trait]
impl StorageEngine for HistoryFaultStorage {
    async fn get(&self, ns: Namespace, key: &[u8]) -> Result<Option<Vec<u8>>, LiteError> {
        self.inner.get(ns, key).await
    }
    async fn put(&self, ns: Namespace, key: &[u8], value: &[u8]) -> Result<(), LiteError> {
        self.inner.put(ns, key, value).await
    }
    async fn delete(&self, ns: Namespace, key: &[u8]) -> Result<(), LiteError> {
        self.inner.delete(ns, key).await
    }
    async fn scan_prefix_from_budgeted(
        &self,
        ns: Namespace,
        prefix: &[u8],
        after_key: Option<&[u8]>,
        max_records: usize,
        max_bytes: usize,
    ) -> Result<crate::storage::engine::PrefixScan, LiteError> {
        self.inner
            .scan_prefix_from_budgeted(ns, prefix, after_key, max_records, max_bytes)
            .await
    }

    async fn scan_prefix(&self, ns: Namespace, prefix: &[u8]) -> Result<Vec<KvPair>, LiteError> {
        self.inner.scan_prefix(ns, prefix).await
    }
    async fn scan_range(
        &self,
        ns: Namespace,
        start: &[u8],
        limit: usize,
    ) -> Result<Vec<KvPair>, LiteError> {
        self.inner.scan_range(ns, start, limit).await
    }
    async fn scan_keys_range(
        &self,
        ns: Namespace,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
        limit: usize,
    ) -> Result<Vec<Vec<u8>>, LiteError> {
        self.inner.scan_keys_range(ns, start, end, limit).await
    }

    async fn scan_range_bounded(
        &self,
        ns: Namespace,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
        limit: Option<usize>,
    ) -> Result<Vec<KvPair>, LiteError> {
        self.inner.scan_range_bounded(ns, start, end, limit).await
    }
    async fn batch_write(&self, ops: &[WriteOp]) -> Result<(), LiteError> {
        let touches_history = ops.iter().any(|op| match op {
            WriteOp::Put { ns, .. } | WriteOp::Delete { ns, .. } => *ns == Namespace::GraphHistory,
        });
        if touches_history {
            if self.pause_next_history.swap(false, Ordering::SeqCst) {
                self.history_entered.notify_one();
                self.history_release.notified().await;
            }
            let fail_this = self.fail_next_history.swap(false, Ordering::SeqCst);
            tokio::task::yield_now().await;
            if fail_this {
                return Err(LiteError::Storage {
                    detail: "injected edge history write error".into(),
                });
            }
        }
        let touches_graph = ops.iter().any(|op| match op {
            WriteOp::Put { ns, .. } | WriteOp::Delete { ns, .. } => *ns == Namespace::Graph,
        });
        if touches_graph && self.fail_next_graph.swap(false, Ordering::SeqCst) {
            return Err(LiteError::Storage {
                detail: "injected graph write error".into(),
            });
        }
        self.inner.batch_write(ops).await
    }
    async fn count(&self, ns: Namespace) -> Result<u64, LiteError> {
        self.inner.count(ns).await
    }
}
