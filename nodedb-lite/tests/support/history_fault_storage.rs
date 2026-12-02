// SPDX-License-Identifier: Apache-2.0

use super::{KvPair, PrefixScan};
use super::{LiteError, PagedbStorageMem, StorageEngine, WriteOp};
use async_trait::async_trait;
use nodedb_types::Namespace;
use std::sync::{
    Arc,
    atomic::{AtomicU8, AtomicUsize, Ordering},
};
use tokio::sync::Notify;

#[derive(Default)]
pub(crate) struct HistoryFaultControl {
    mode: AtomicU8,
    entered: Notify,
    resume: Notify,
    batches: AtomicUsize,
}

impl HistoryFaultControl {
    pub(crate) fn store(&self, mode: u8, ordering: Ordering) {
        self.mode.store(mode, ordering);
    }

    pub(crate) async fn entered(&self) {
        tokio::time::timeout(std::time::Duration::from_secs(5), self.entered.notified())
            .await
            .expect("fault point reached");
    }

    pub(crate) fn resume(&self) {
        self.resume.notify_one();
    }

    pub(crate) fn batches(&self) -> usize {
        self.batches.load(Ordering::SeqCst)
    }

    async fn pause(&self) {
        self.entered.notify_one();
        self.resume.notified().await;
    }
}

pub(crate) struct HistoryFaultStorage<S = PagedbStorageMem> {
    pub(crate) inner: S,
    pub(crate) mode: Arc<HistoryFaultControl>,
}

#[async_trait]
impl<S: StorageEngine> StorageEngine for HistoryFaultStorage<S> {
    async fn get(&self, ns: Namespace, key: &[u8]) -> Result<Option<Vec<u8>>, LiteError> {
        if ns == Namespace::Meta && key == b"source_commit_receipt" {
            match self.mode.mode.load(Ordering::SeqCst) {
                4 => {
                    self.mode.mode.store(0, Ordering::SeqCst);
                    self.mode.pause().await;
                }
                7 => {
                    return Err(LiteError::Storage {
                        detail: "injected receipt read error".into(),
                    });
                }
                8 => return Ok(Some(b"unrelated receipt".to_vec())),
                _ => {}
            }
        }
        self.inner.get(ns, key).await
    }
    async fn put(&self, ns: Namespace, key: &[u8], value: &[u8]) -> Result<(), LiteError> {
        self.inner.put(ns, key, value).await
    }
    async fn delete(&self, ns: Namespace, key: &[u8]) -> Result<(), LiteError> {
        self.inner.delete(ns, key).await
    }
    async fn scan_prefix(&self, ns: Namespace, prefix: &[u8]) -> Result<Vec<KvPair>, LiteError> {
        self.inner.scan_prefix(ns, prefix).await
    }
    async fn scan_prefix_bounded(
        &self,
        ns: Namespace,
        prefix: &[u8],
        limit: usize,
    ) -> Result<Vec<KvPair>, LiteError> {
        self.inner.scan_prefix_bounded(ns, prefix, limit).await
    }
    async fn scan_prefix_budgeted(
        &self,
        ns: Namespace,
        prefix: &[u8],
        max_records: usize,
        max_bytes: usize,
    ) -> Result<PrefixScan, LiteError> {
        self.inner
            .scan_prefix_budgeted(ns, prefix, max_records, max_bytes)
            .await
    }
    async fn scan_prefix_from_budgeted(
        &self,
        ns: Namespace,
        prefix: &[u8],
        after_key: Option<&[u8]>,
        max_records: usize,
        max_bytes: usize,
    ) -> Result<PrefixScan, LiteError> {
        self.inner
            .scan_prefix_from_budgeted(ns, prefix, after_key, max_records, max_bytes)
            .await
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
        // Mode 10 refuses the next batch that deletes a strict row. Mode 11
        // refuses the next batch that deletes a stored index definition.
        let refused = match self.mode.mode.load(Ordering::SeqCst) {
            10 => ops.iter().any(|op| {
                matches!(
                    op,
                    WriteOp::Delete {
                        ns: Namespace::Strict,
                        ..
                    }
                )
            }),
            11 => ops.iter().any(|op| {
                matches!(
                    op,
                    WriteOp::Delete { ns: Namespace::Meta, key } if key.starts_with(b"\xFFidx\x02")
                )
            }),
            _ => false,
        };
        if refused {
            self.mode.mode.store(0, Ordering::SeqCst);
            return Err(LiteError::Storage {
                detail: "injected refused batch".into(),
            });
        }
        if ops.iter().any(|op| {
            matches!(
                op,
                WriteOp::Put {
                    ns: Namespace::DocumentHistory,
                    ..
                }
            )
        }) {
            self.mode.batches.fetch_add(1, Ordering::SeqCst);
            let mode = self.mode.mode.load(Ordering::SeqCst);
            if mode == 2 || mode == 9 {
                self.mode.mode.store(0, Ordering::SeqCst);
                self.mode.pause().await;
            }
            if mode == 1 {
                return Err(LiteError::Storage {
                    detail: "injected document history write error".into(),
                });
            }
            if matches!(mode, 3 | 5 | 6 | 9) {
                self.inner.batch_write(ops).await?;
                if mode == 5 || mode == 9 {
                    self.mode.mode.store(7, Ordering::SeqCst);
                } else if mode == 6 {
                    self.mode.mode.store(8, Ordering::SeqCst);
                }
                return Err(LiteError::Storage {
                    detail: "injected committed document history response error".into(),
                });
            }
        }
        self.inner.batch_write(ops).await
    }
    async fn count(&self, ns: Namespace) -> Result<u64, LiteError> {
        self.inner.count(ns).await
    }
}
