// SPDX-License-Identifier: Apache-2.0

//! Deterministic storage interruptions for outbound ownership tests.

use crate::{
    error::LiteError,
    nodedb::lock_ext::LockExt,
    storage::{
        engine::{KvPair, StorageEngine, WriteOp},
        pagedb_storage::PagedbStorageMem,
    },
};
use nodedb_types::Namespace;
use std::sync::{
    Mutex,
    atomic::{AtomicUsize, Ordering},
};
use tokio::sync::Notify;

#[derive(Clone, Copy)]
pub(in crate::sync::outbound::fts) enum Interruption {
    ErrorBefore,
    ErrorAfter,
    PauseBefore,
    PauseAfter,
    BackpressureAfter,
    PanicBefore,
    PanicAfter,
}

pub(in crate::sync::outbound::fts) struct PutRule {
    pub namespace: Namespace,
    pub skip: usize,
    pub interruption: Interruption,
}

pub(in crate::sync::outbound::fts) struct InterruptedStorage {
    pub inner: PagedbStorageMem,
    pub rule: Mutex<Option<PutRule>>,
    pub scan_error: Mutex<Option<Namespace>>,
    pub pause_scan_after: Mutex<Option<Namespace>>,
    pub get_backpressure: Mutex<Option<Namespace>>,
    pub payload_scans: AtomicUsize,
    pub key_scans: AtomicUsize,
    pub entered: Notify,
    pub resume: Notify,
}

impl InterruptedStorage {
    pub async fn new() -> Self {
        Self {
            inner: PagedbStorageMem::open_in_memory().await.unwrap(),
            rule: Mutex::new(None),
            scan_error: Mutex::new(None),
            pause_scan_after: Mutex::new(None),
            get_backpressure: Mutex::new(None),
            payload_scans: AtomicUsize::new(0),
            key_scans: AtomicUsize::new(0),
            entered: Notify::new(),
            resume: Notify::new(),
        }
    }

    fn interruption(&self, namespace: Namespace) -> Option<Interruption> {
        let mut rule = self.rule.lock_or_recover();
        if let Some(current) = rule.as_mut()
            && current.namespace == namespace
        {
            if current.skip == 0 {
                return rule.take().map(|rule| rule.interruption);
            }
            current.skip -= 1;
        }
        None
    }

    async fn before(&self, interruption: Option<Interruption>) -> Result<(), LiteError> {
        match interruption {
            Some(Interruption::ErrorBefore) => Err(LiteError::Storage {
                detail: "injected pre-commit storage error".into(),
            }),
            Some(Interruption::PanicBefore) => panic!("injected pre-commit panic"),
            Some(Interruption::PauseBefore) => {
                self.entered.notify_one();
                self.resume.notified().await;
                Ok(())
            }
            _ => Ok(()),
        }
    }

    async fn after(&self, interruption: Option<Interruption>) -> Result<(), LiteError> {
        match interruption {
            Some(Interruption::ErrorAfter) => Err(LiteError::Storage {
                detail: "injected post-commit storage error".into(),
            }),
            Some(Interruption::BackpressureAfter) => Err(LiteError::Backpressure {
                detail: "injected post-commit backpressure".into(),
            }),
            Some(Interruption::PanicAfter) => panic!("injected post-commit panic"),
            Some(Interruption::PauseAfter) => {
                self.entered.notify_one();
                self.resume.notified().await;
                Ok(())
            }
            _ => Ok(()),
        }
    }
}

#[cfg_attr(not(target_arch = "wasm32"), async_trait::async_trait)]
#[cfg_attr(target_arch = "wasm32", async_trait::async_trait(?Send))]
impl StorageEngine for InterruptedStorage {
    async fn get(&self, ns: Namespace, key: &[u8]) -> Result<Option<Vec<u8>>, LiteError> {
        let excluded = {
            let mut target = self.get_backpressure.lock_or_recover();
            if *target == Some(ns) {
                target.take();
                true
            } else {
                false
            }
        };
        if excluded {
            return Err(LiteError::Backpressure {
                detail: "injected read backpressure".into(),
            });
        }
        self.inner.get(ns, key).await
    }

    async fn put(&self, ns: Namespace, key: &[u8], value: &[u8]) -> Result<(), LiteError> {
        let interruption = self.interruption(ns);
        self.before(interruption).await?;
        self.inner.put(ns, key, value).await?;
        self.after(interruption).await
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
        self.payload_scans.fetch_add(1, Ordering::SeqCst);
        let excluded = {
            let mut target = self.scan_error.lock_or_recover();
            if *target == Some(ns) {
                target.take();
                true
            } else {
                false
            }
        };
        if excluded {
            return Err(LiteError::Storage {
                detail: "injected drain storage error".into(),
            });
        }
        let result = self
            .inner
            .scan_prefix_from_budgeted(ns, prefix, after_key, max_records, max_bytes)
            .await;
        let pause = {
            let mut target = self.pause_scan_after.lock_or_recover();
            if *target == Some(ns) {
                target.take();
                true
            } else {
                false
            }
        };
        if pause {
            self.entered.notify_one();
            self.resume.notified().await;
        }
        result
    }

    async fn scan_prefix(&self, ns: Namespace, prefix: &[u8]) -> Result<Vec<KvPair>, LiteError> {
        self.payload_scans.fetch_add(1, Ordering::SeqCst);
        self.inner.scan_prefix(ns, prefix).await
    }
    async fn batch_write(&self, ops: &[WriteOp]) -> Result<(), LiteError> {
        let interruption = ops.iter().find_map(|op| {
            let namespace = match op {
                WriteOp::Put { ns, .. } | WriteOp::Delete { ns, .. } => *ns,
            };
            self.interruption(namespace)
        });
        self.before(interruption).await?;
        self.inner.batch_write(ops).await?;
        self.after(interruption).await
    }
    async fn count(&self, ns: Namespace) -> Result<u64, LiteError> {
        self.inner.count(ns).await
    }
    async fn scan_range(
        &self,
        ns: Namespace,
        start: &[u8],
        limit: usize,
    ) -> Result<Vec<KvPair>, LiteError> {
        self.payload_scans.fetch_add(1, Ordering::SeqCst);
        let excluded = {
            let mut target = self.scan_error.lock_or_recover();
            if *target == Some(ns) {
                target.take();
                true
            } else {
                false
            }
        };
        if excluded {
            return Err(LiteError::Storage {
                detail: "injected drain storage error".into(),
            });
        }
        let result = self.inner.scan_range(ns, start, limit).await;
        let pause = {
            let mut target = self.pause_scan_after.lock_or_recover();
            if *target == Some(ns) {
                target.take();
                true
            } else {
                false
            }
        };
        if pause {
            self.entered.notify_one();
            self.resume.notified().await;
        }
        result
    }

    async fn scan_keys_range(
        &self,
        ns: Namespace,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
        limit: usize,
    ) -> Result<Vec<Vec<u8>>, LiteError> {
        self.key_scans.fetch_add(1, Ordering::SeqCst);
        let excluded = {
            let mut target = self.scan_error.lock_or_recover();
            if *target == Some(ns) {
                target.take();
                true
            } else {
                false
            }
        };
        if excluded {
            return Err(LiteError::Storage {
                detail: "injected drain storage error".into(),
            });
        }
        self.inner.scan_keys_range(ns, start, end, limit).await
    }

    async fn scan_range_bounded(
        &self,
        ns: Namespace,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
        limit: Option<usize>,
    ) -> Result<Vec<KvPair>, LiteError> {
        self.payload_scans.fetch_add(1, Ordering::SeqCst);
        self.inner.scan_range_bounded(ns, start, end, limit).await
    }
}

#[tokio::test]
async fn bounded_continuation_preserves_scan_interruptions_and_counts() {
    use crate::storage::engine::PrefixScanLimit;

    let storage = InterruptedStorage::new().await;
    let ns = Namespace::FtsIndexPending;
    for key in [b"p1", b"p2", b"p3"] {
        storage.inner.put(ns, key, b"v").await.unwrap();
    }
    *storage.scan_error.lock_or_recover() = Some(ns);
    assert!(matches!(
        storage.scan_prefix_from_budgeted(ns, b"p", None, 1, 3).await,
        Err(LiteError::Storage { detail }) if detail == "injected drain storage error"
    ));
    assert!(storage.scan_error.lock_or_recover().is_none());
    assert_eq!(storage.payload_scans.load(Ordering::SeqCst), 1);

    *storage.pause_scan_after.lock_or_recover() = Some(ns);
    let scan = storage.scan_prefix_from_budgeted(ns, b"p", Some(b"p1"), 1, 3);
    let release = async {
        storage.entered.notified().await;
        assert!(storage.pause_scan_after.lock_or_recover().is_none());
        assert_eq!(storage.payload_scans.load(Ordering::SeqCst), 2);
        storage.resume.notify_one();
    };
    let (result, ()) = tokio::time::timeout(std::time::Duration::from_secs(5), async {
        tokio::join!(scan, release)
    })
    .await
    .unwrap();
    let batch = result.unwrap();
    assert_eq!(batch.entries, vec![(b"p2".to_vec(), b"v".to_vec())]);
    assert_eq!(batch.limit, Some(PrefixScanLimit::Records));
    assert!(matches!(
        storage
            .scan_prefix_from_budgeted(ns, b"p", Some(b"p1"), 1, 2)
            .await,
        Err(LiteError::Backpressure { .. })
    ));
    assert_eq!(storage.payload_scans.load(Ordering::SeqCst), 3);
}
