// SPDX-License-Identifier: Apache-2.0
//! A COMMIT interrupted at its storage batch leaves the block whole or
//! absent after reopen. The block writes schemaless, strict, columnar, KV
//! and vector rows, so every engine's staged state joins the one batch.

use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use async_trait::async_trait;
use nodedb_lite::storage::columnar_segment_ext::ColumnarSegmentExt;
use nodedb_lite::storage::engine::{KvPair, PrefixScan};
use nodedb_lite::storage::vector_segment_ext::VectorSegmentExt;
use nodedb_lite::{
    Encryption, LiteError, NodeDbLite, PagedbStorageDefault, StorageEngine, WriteOp,
};
use nodedb_types::Namespace;
use nodedb_types::value::Value;

use super::support::{ids, run, sql};

/// How the next commit batch ends.
#[derive(Clone, Copy)]
enum Fault {
    /// The batch fails before any write lands.
    Lost,
    /// The batch lands, and the process dies before it reports.
    LandedUnreported,
}

/// On-disk storage that interrupts the next batch carrying a source
/// commit receipt, once armed.
struct CrashStorage {
    inner: PagedbStorageDefault,
    armed: Arc<AtomicBool>,
    fault: Fault,
}

fn interrupted() -> LiteError {
    LiteError::Storage {
        detail: "injected crash at the commit batch".into(),
    }
}

#[async_trait]
impl StorageEngine for CrashStorage {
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
    ) -> Result<PrefixScan, LiteError> {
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
        let receipt = ops.iter().any(|op| {
            matches!(op, WriteOp::Put { ns: Namespace::Meta, key, .. }
                if key == b"source_commit_receipt")
        });
        if !receipt || !self.armed.swap(false, Ordering::SeqCst) {
            return self.inner.batch_write(ops).await;
        }
        match self.fault {
            Fault::Lost => Err(interrupted()),
            Fault::LandedUnreported => {
                self.inner.batch_write(ops).await?;
                Err(interrupted())
            }
        }
    }
    async fn count(&self, ns: Namespace) -> Result<u64, LiteError> {
        self.inner.count(ns).await
    }
    fn as_vector_segment_ext(&self) -> Option<&dyn VectorSegmentExt> {
        self.inner.as_vector_segment_ext()
    }
    fn as_columnar_segment_ext(&self) -> Option<&dyn ColumnarSegmentExt> {
        self.inner.as_columnar_segment_ext()
    }
}

async fn open_crash(path: &Path, fault: Fault) -> (Arc<NodeDbLite<CrashStorage>>, Arc<AtomicBool>) {
    let inner = PagedbStorageDefault::open(path, Encryption::Plaintext)
        .await
        .expect("on-disk storage");
    let armed = Arc::new(AtomicBool::new(false));
    let storage = CrashStorage {
        inner,
        armed: Arc::clone(&armed),
        fault,
    };
    let db = NodeDbLite::open(storage).await.expect("open database");
    (db, armed)
}

/// Every engine's collection, each with row `a`.
async fn seed_engines<S: StorageEngine>(db: &NodeDbLite<S>) {
    sql(db, "CREATE COLLECTION docs").await;
    sql(db, "INSERT INTO docs (id, n) VALUES ('a', 1)").await;
    sql(
        db,
        "CREATE COLLECTION typed (id TEXT NOT NULL PRIMARY KEY, n INT, emb VECTOR(2)) \
         WITH storage = 'strict'",
    )
    .await;
    sql(
        db,
        "INSERT INTO typed (id, n, emb) VALUES ('a', 1, ARRAY[1.0, 0.0])",
    )
    .await;
    sql(
        db,
        "CREATE COLLECTION cols (id TEXT PRIMARY KEY, n BIGINT) WITH (engine='columnar')",
    )
    .await;
    sql(db, "INSERT INTO cols (id, n) VALUES ('a', 1)").await;
    sql(
        db,
        "CREATE COLLECTION cache (id TEXT PRIMARY KEY, n BIGINT) WITH (engine='kv')",
    )
    .await;
    sql(db, "INSERT INTO cache (id, n) VALUES ('a', 1)").await;
}

const COLLECTIONS: [&str; 4] = ["docs", "typed", "cols", "cache"];

/// Stage row `b` in every collection, then COMMIT with the fault armed.
async fn interrupted_commit(path: &Path, fault: Fault) {
    let (db, armed) = open_crash(path, fault).await;
    seed_engines(&db).await;
    let mut session = db.session();
    run(&mut session, "BEGIN").await;
    run(&mut session, "INSERT INTO docs (id, n) VALUES ('b', 2)").await;
    run(
        &mut session,
        "INSERT INTO typed (id, n, emb) VALUES ('b', 2, ARRAY[0.0, 1.0])",
    )
    .await;
    run(&mut session, "INSERT INTO cols (id, n) VALUES ('b', 2)").await;
    run(&mut session, "INSERT INTO cache (id, n) VALUES ('b', 2)").await;
    armed.store(true, Ordering::SeqCst);
    // A lost batch fails the COMMIT. A landed one resolves through its
    // receipt, so the COMMIT reports success.
    let committed = session.execute_sql("COMMIT", &[]).await;
    match fault {
        Fault::Lost => assert!(committed.is_err(), "the lost batch fails the COMMIT"),
        Fault::LandedUnreported => {
            committed.expect("the landed batch resolves through its receipt");
        }
    }
    drop(session);
    drop(db);
}

/// Run [`interrupted_commit`] on its own runtime, then shut that runtime
/// down. The shutdown ends every task the database spawned, as the death of
/// the process does. A commit task left with an unknown outcome holds the
/// storage until the database closes, so a plain drop releases the store
/// only once that task next runs.
async fn crash(path: &Path, fault: Fault) {
    let path = path.to_path_buf();
    tokio::task::spawn_blocking(move || {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .expect("crash runtime");
        runtime.block_on(interrupted_commit(&path, fault));
        drop(runtime);
    })
    .await
    .expect("crashed process");
}

async fn rows_after_reopen(path: &Path) -> Vec<Vec<String>> {
    let storage = PagedbStorageDefault::open(path, Encryption::Plaintext)
        .await
        .expect("reopen storage");
    let db = NodeDbLite::open(storage).await.expect("reopen database");
    let mut rows = Vec::new();
    for collection in COLLECTIONS {
        rows.push(ids(&sql(
            &db,
            &format!("SELECT id FROM {collection} ORDER BY id"),
        )
        .await));
    }
    let nearest = sql(
        &db,
        "SELECT id FROM typed ORDER BY vector_distance(emb, ARRAY[0.0, 1.0]) LIMIT 1",
    )
    .await
    .rows;
    rows.push(
        nearest
            .into_iter()
            .map(|row| match row.into_iter().next() {
                Some(Value::String(id)) => id,
                other => panic!("id is {other:?}"),
            })
            .collect(),
    );
    db.shutdown().await;
    rows
}

#[tokio::test]
async fn a_lost_commit_batch_leaves_no_engine_written() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("lost.pagedb");
    crash(&path, Fault::Lost).await;
    let rows = rows_after_reopen(&path).await;
    for (collection, ids) in COLLECTIONS.iter().zip(&rows) {
        assert_eq!(ids, &["a"], "{collection}");
    }
    assert_eq!(rows[4], ["a"], "the vector index holds no staged vector");
}

#[tokio::test]
async fn a_landed_commit_batch_leaves_every_engine_written() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("landed.pagedb");
    crash(&path, Fault::LandedUnreported).await;
    let rows = rows_after_reopen(&path).await;
    for (collection, ids) in COLLECTIONS.iter().zip(&rows) {
        assert_eq!(ids, &["a", "b"], "{collection}");
    }
    assert_eq!(rows[4], ["b"], "the vector index holds the staged vector");
}
