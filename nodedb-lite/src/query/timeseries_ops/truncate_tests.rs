// SPDX-License-Identifier: Apache-2.0

use nodedb_types::timeseries::{MetricSample, TimeRange};

use super::*;
use crate::query::engine::test_engine;

#[tokio::test]
async fn truncate_without_schema_clears_metric_engine() {
    let engine = test_engine().await;
    for i in 0..3 {
        engine.timeseries.lock().expect("ts").ingest_metric(
            "raw",
            "cpu",
            Vec::new(),
            MetricSample {
                timestamp_ms: i,
                value: 1.0,
            },
        );
    }
    let r = truncate(&engine, "raw").await.expect("truncate");
    assert_eq!(r.command.as_deref(), Some("TRUNCATE"));
    assert_eq!(r.rows_affected, 0);
    assert!(
        engine
            .timeseries
            .lock()
            .expect("ts")
            .scan("raw", &TimeRange::new(0, i64::MAX))
            .expect("native rows")
            .is_empty()
    );
}

#[cfg(not(target_arch = "wasm32"))]
#[tokio::test]
async fn clear_overlays_runs_inside_at_publish_without_post_commit_leak() {
    use std::collections::BTreeMap;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{Arc, Mutex};

    use async_trait::async_trait;
    use nodedb_types::Namespace;
    use nodedb_types::columnar::{ColumnDef, ColumnType, ColumnarProfile, ColumnarSchema};
    use nodedb_types::text_search::TextSearchParams;

    use crate::PagedbStorageMem;
    use crate::engine::fts::FtsState;
    use crate::engine::fts::checkpoint::format::{LAYOUT_KEY, LAYOUT_PER_FIELD};
    use crate::engine::fts::checkpoint::{checkpoint_compatible, persist_checkpoint_complete};
    use crate::engine::fts::manager::TextStamp;
    use crate::nodedb::LockExt;
    use crate::query::columnar_ops::writes::truncate_coordinated;
    use crate::query::engine::{
        LiteQueryEngineParams, test_governor, test_kv_local, test_scoped_memory,
    };
    use crate::storage::engine::{KvPair, PrefixScan, WriteOp};
    use crate::storage::publish_hook::{CommitId, PublishHook};
    use crate::storage::snapshot::OrdinalDraws;

    struct ProbeStorage {
        inner: PagedbStorageMem,
        fts: Mutex<Option<Arc<FtsState>>>,
        collection: &'static str,
        fail_truncate: AtomicBool,
        hits_in_at_publish: Mutex<Option<usize>>,
    }

    struct ObservingHook<'a> {
        inner: &'a mut dyn PublishHook,
        fts: Option<Arc<FtsState>>,
        collection: &'static str,
        hits_in_at_publish: &'a Mutex<Option<usize>>,
    }

    impl PublishHook for ObservingHook<'_> {
        fn after_durable(&mut self, commit: CommitId) {
            self.inner.after_durable(commit);
        }
        fn at_publish(&mut self, commit: CommitId) {
            self.inner.at_publish(commit);
            if let Some(fts) = &self.fts {
                let hits = fts
                    .manager
                    .lock_or_recover()
                    .search(
                        self.collection,
                        "",
                        "alpha",
                        10,
                        &TextSearchParams::default(),
                    )
                    .expect("fts search")
                    .len();
                *self.hits_in_at_publish.lock_or_recover() = Some(hits);
            }
        }
        fn ran(&self) -> bool {
            self.inner.ran()
        }
        fn draws(&self) -> Option<&OrdinalDraws> {
            self.inner.draws()
        }
    }

    #[async_trait]
    impl StorageEngine for ProbeStorage {
        async fn get(&self, ns: Namespace, key: &[u8]) -> Result<Option<Vec<u8>>, LiteError> {
            self.inner.get(ns, key).await
        }
        async fn put(&self, ns: Namespace, key: &[u8], value: &[u8]) -> Result<(), LiteError> {
            self.inner.put(ns, key, value).await
        }
        async fn delete(&self, ns: Namespace, key: &[u8]) -> Result<(), LiteError> {
            self.inner.delete(ns, key).await
        }
        async fn scan_prefix(
            &self,
            ns: Namespace,
            prefix: &[u8],
        ) -> Result<Vec<KvPair>, LiteError> {
            self.inner.scan_prefix(ns, prefix).await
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
            self.inner.batch_write(ops).await
        }
        async fn batch_write_published(
            &self,
            ops: &[WriteOp],
            hook: &mut dyn PublishHook,
        ) -> Result<Option<CommitId>, LiteError> {
            let is_truncate = ops.iter().any(|op| {
                matches!(
                    op,
                    WriteOp::Put {
                        ns: Namespace::Meta,
                        key,
                        ..
                    } if key == b"fts_checkpoint_state"
                )
            });
            if is_truncate && self.fail_truncate.swap(false, Ordering::SeqCst) {
                return Err(LiteError::Storage {
                    detail: "injected pre-commit truncate error".into(),
                });
            }
            let fts = self.fts.lock_or_recover().clone();
            let mut wrapped = ObservingHook {
                inner: hook,
                fts: if is_truncate { fts } else { None },
                collection: self.collection,
                hits_in_at_publish: &self.hits_in_at_publish,
            };
            self.inner.batch_write_published(ops, &mut wrapped).await
        }
        async fn count(&self, ns: Namespace) -> Result<u64, LiteError> {
            self.inner.count(ns).await
        }
    }

    let storage = Arc::new(ProbeStorage {
        inner: PagedbStorageMem::open_in_memory().await.expect("storage"),
        fts: Mutex::new(None),
        collection: "docs",
        fail_truncate: AtomicBool::new(false),
        hits_in_at_publish: Mutex::new(None),
    });
    let governor = test_governor();
    let fts_state = Arc::new(FtsState::new(Arc::clone(&governor)));
    *storage.fts.lock_or_recover() = Some(Arc::clone(&fts_state));
    let engine = LiteQueryEngine::new(LiteQueryEngineParams {
        crdt: Arc::new(Mutex::new(
            crate::engine::crdt::CrdtEngine::new(1).expect("crdt"),
        )),
        strict: Arc::new(crate::engine::strict::StrictEngine::new(Arc::clone(
            &storage,
        ))),
        columnar: Arc::new(crate::engine::columnar::ColumnarEngine::new_with_commits(
            Arc::clone(&storage),
            test_scoped_memory(&governor, nodedb_mem::EngineId::Columnar),
            Arc::clone(&fts_state.commits),
        )),
        htap: Arc::new(crate::engine::htap::HtapBridge::new()),
        storage: Arc::clone(&storage),
        timeseries: Arc::new(Mutex::new(
            crate::engine::timeseries::engine::TimeseriesEngine::new(),
        )),
        vector_state: Arc::new(crate::engine::vector::VectorState::new(
            Arc::clone(&storage),
            100,
            test_scoped_memory(&governor, nodedb_mem::EngineId::Vector),
        )),
        array_state: Arc::new(tokio::sync::Mutex::new(
            crate::engine::array::engine::ArrayEngineState::open(&storage)
                .await
                .expect("array"),
        )),
        fts_state: Arc::clone(&fts_state),
        sparse_state: Arc::new(crate::engine::sparse_vector::SparseVectorState::new()),
        spatial: Arc::new(Mutex::new(
            crate::engine::spatial::SpatialIndexManager::new(test_scoped_memory(
                &governor,
                nodedb_mem::EngineId::Spatial,
            )),
        )),
        csr: Arc::new(Mutex::new(std::collections::HashMap::new())),
        governor,
        kv_local: test_kv_local(),
    });

    let schema = ColumnarSchema::new(vec![
        ColumnDef::required("id", ColumnType::Int64).with_primary_key(),
        ColumnDef::nullable("body", ColumnType::String),
    ])
    .expect("schema");
    engine
        .columnar
        .create_collection("docs", schema, ColumnarProfile::Plain, false)
        .await
        .expect("create");
    fts_state
        .manager
        .lock_or_recover()
        .index_document_at("docs", "1", "alpha", TextStamp::transient(10))
        .expect("index text");
    storage
        .put(Namespace::Fts, LAYOUT_KEY, &[LAYOUT_PER_FIELD])
        .await
        .expect("fts layout");
    persist_checkpoint_complete(&*storage, &BTreeMap::new())
        .await
        .expect("mark fts complete");

    // Pre-commit error rolls back checkpoint_incomplete_op and leaves FTS postings intact.
    storage.fail_truncate.store(true, Ordering::SeqCst);
    assert!(truncate(&engine, "docs").await.is_err());
    assert!(
        checkpoint_compatible(&*storage, &BTreeMap::new())
            .await
            .expect("compatible")
    );
    assert_eq!(
        fts_state
            .manager
            .lock_or_recover()
            .search("docs", "", "alpha", 10, &TextSearchParams::default())
            .expect("search after failed truncate")
            .len(),
        1
    );

    // Successful truncate clears text postings inside `at_publish` and marks checkpoint incomplete.
    truncate(&engine, "docs").await.expect("truncate");
    assert_eq!(*storage.hits_in_at_publish.lock_or_recover(), Some(0));
    assert!(
        !checkpoint_compatible(&*storage, &BTreeMap::new())
            .await
            .expect("checkpoint incomplete")
    );

    // TruncateEnd::Erase also clears postings inside `at_publish`.
    fts_state
        .manager
        .lock_or_recover()
        .index_document_at("docs", "2", "alpha", TextStamp::transient(20))
        .expect("reindex text");
    *storage.hits_in_at_publish.lock_or_recover() = None;
    truncate_coordinated(&engine, None, "docs", TruncateMode::EraseHistory)
        .await
        .expect("erase truncate");
    assert_eq!(*storage.hits_in_at_publish.lock_or_recover(), Some(0));
}
