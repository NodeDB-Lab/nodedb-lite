// SPDX-License-Identifier: Apache-2.0

//! `graph_insert_edges` and `graph_delete_edges` write each call as one
//! unit: every edge lands, or none does. A bitemporal collection keeps each
//! edge's valid time in its history.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use async_trait::async_trait;
use nodedb_client::NodeDbGraph;
use nodedb_lite::engine::graph::history::{self, EdgeValidTime};
use nodedb_lite::storage::engine::KvPair;
use nodedb_lite::{LiteError, NodeDbLite, PagedbStorageMem, StorageEngine, WriteOp};
use nodedb_types::Namespace;
use nodedb_types::error::{ErrorCode, NodeDbError};
use nodedb_types::graph::Direction;
use nodedb_types::id::{EdgeId, NodeId};
use nodedb_types::protocol::{EdgeWrite, MAX_EDGES_PER_STATEMENT};
use nodedb_types::value::Value;

/// In-memory storage that refuses every batch write touching edge history
/// while `fail_history` is set.
///
/// A history batch also yields once before it completes, so another task
/// runs while a unit waits on its history write. The first history batch
/// to arrive after `fail_next_history` is set fails after its yield. The
/// first to arrive after `pause_next_history` is set signals
/// `history_entered`, then waits for `history_release`.
struct HistoryFaultStorage {
    inner: PagedbStorageMem,
    fail_history: Arc<AtomicBool>,
    fail_next_history: AtomicBool,
    pause_next_history: AtomicBool,
    history_entered: tokio::sync::Notify,
    history_release: tokio::sync::Notify,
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
    ) -> Result<nodedb_lite::storage::engine::PrefixScan, LiteError> {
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
            if fail_this || self.fail_history.load(Ordering::SeqCst) {
                return Err(LiteError::Storage {
                    detail: "injected edge history write error".into(),
                });
            }
        }
        self.inner.batch_write(ops).await
    }
    async fn count(&self, ns: Namespace) -> Result<u64, LiteError> {
        self.inner.count(ns).await
    }
}

fn node(id: &str) -> NodeId {
    NodeId::from_validated(id.to_string())
}

fn edge(src: &str, dst: &str, label: &str) -> EdgeWrite {
    EdgeWrite::new(node(src), node(dst), label)
}

fn edge_id(src: &str, dst: &str, label: &str) -> EdgeId {
    EdgeId::try_first(node(src), node(dst), label).unwrap()
}

async fn open() -> Arc<NodeDbLite<PagedbStorageMem>> {
    let storage = PagedbStorageMem::open_in_memory().await.unwrap();
    NodeDbLite::open(storage).await.unwrap()
}

/// Open a database whose `collection` is bitemporal, over storage that
/// refuses history writes while the returned flag is set.
async fn open_faulty(collection: &str) -> (Arc<NodeDbLite<HistoryFaultStorage>>, Arc<AtomicBool>) {
    let fail_history = Arc::new(AtomicBool::new(false));
    let storage = HistoryFaultStorage {
        inner: PagedbStorageMem::open_in_memory().await.unwrap(),
        fail_history: Arc::clone(&fail_history),
        fail_next_history: AtomicBool::new(false),
        pause_next_history: AtomicBool::new(false),
        history_entered: tokio::sync::Notify::new(),
        history_release: tokio::sync::Notify::new(),
    };
    history::set_bitemporal(&storage, collection, true)
        .await
        .unwrap();
    (NodeDbLite::open(storage).await.unwrap(), fail_history)
}

async fn edge_count<S: StorageEngine>(db: &NodeDbLite<S>, collection: &str) -> u64 {
    db.graph_stats(Some(collection), None)
        .await
        .unwrap()
        .first()
        .map_or(0, |s| s.edge_count)
}

/// The live edges that leave `from`. A one-hop traversal also returns the
/// edges between the nodes it reaches, so the count keeps only edges from
/// `from`.
async fn out_degree<S: StorageEngine>(db: &NodeDbLite<S>, collection: &str, from: &str) -> usize {
    db.graph_traverse(collection, &node(from), 1, Direction::Out, None)
        .await
        .unwrap()
        .edges
        .iter()
        .filter(|edge| edge.from.as_str() == from)
        .count()
}

async fn history_rows<S: StorageEngine>(db: &NodeDbLite<S>, collection: &str) -> usize {
    history::collection_rows(db.storage(), collection)
        .await
        .unwrap()
        .len()
}

#[tokio::test]
async fn batch_insert_then_delete_counts_live_edges() {
    let db = open().await;
    let mut weighted = edge("a", "b", "E");
    weighted
        .properties
        .insert("weight".into(), Value::Integer(3));
    let written = db
        .graph_insert_edges("g", &[weighted, edge("a", "c", "E"), edge("b", "c", "E")])
        .await
        .unwrap();
    assert_eq!(written, 3);
    assert_eq!(edge_count(&db, "g").await, 3);
    assert_eq!(out_degree(&db, "g", "a").await, 2);

    let deleted = db
        .graph_delete_edges(
            "g",
            &[
                edge_id("a", "b", "E"),
                edge_id("a", "c", "E"),
                edge_id("a", "b", "E"),
                edge_id("x", "y", "E"),
            ],
        )
        .await
        .unwrap();
    assert_eq!(
        deleted, 2,
        "a repeated edge and an absent edge count nothing"
    );
    assert_eq!(edge_count(&db, "g").await, 1);
    assert_eq!(out_degree(&db, "g", "a").await, 0);
    assert_eq!(out_degree(&db, "g", "b").await, 1);
}

#[tokio::test]
async fn an_over_cap_call_is_refused_whole_and_writes_nothing() {
    let db = open().await;
    let edges: Vec<EdgeWrite> = (0..=MAX_EDGES_PER_STATEMENT)
        .map(|i| edge("a", &format!("n{i}"), "E"))
        .collect();
    let err: NodeDbError = db.graph_insert_edges("g", &edges).await.unwrap_err();
    assert_eq!(err.code(), ErrorCode::PROGRAM_LIMIT_EXCEEDED, "{err}");
    assert_eq!(edge_count(&db, "g").await, 0);
    assert_eq!(out_degree(&db, "g", "a").await, 0);

    db.graph_insert_edges("g", &[edge("a", "n0", "E")])
        .await
        .unwrap();
    let ids: Vec<EdgeId> = (0..=MAX_EDGES_PER_STATEMENT)
        .map(|i| edge_id("a", &format!("n{i}"), "E"))
        .collect();
    let err = db.graph_delete_edges("g", &ids).await.unwrap_err();
    assert_eq!(err.code(), ErrorCode::PROGRAM_LIMIT_EXCEEDED, "{err}");
    assert_eq!(
        edge_count(&db, "g").await,
        1,
        "a refused delete removes nothing"
    );
}

#[tokio::test]
async fn a_refused_edge_mid_batch_writes_nothing() {
    let db = open().await;
    let err = db
        .graph_insert_edges(
            "g",
            &[
                edge("a", "b", "E"),
                edge("a", "c", "E\n"),
                edge("a", "d", "E"),
            ],
        )
        .await
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::BAD_REQUEST, "{err}");

    let mut empty_interval = edge("a", "c", "E");
    empty_interval.valid_from_ms = Some(10);
    empty_interval.valid_until_ms = Some(10);
    let err = db
        .graph_insert_edges("g", &[edge("a", "b", "E"), empty_interval])
        .await
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::BAD_REQUEST, "{err}");

    assert_eq!(edge_count(&db, "g").await, 0);
    assert_eq!(out_degree(&db, "g", "a").await, 0);
}

/// The history batch is the unit's durable commit. When it fails, the CRDT
/// rows and the CSR stay as they were before the unit.
#[tokio::test]
async fn a_failed_history_write_leaves_no_edge_written_or_removed() {
    let (db, fail_history) = open_faulty("h").await;
    db.graph_insert_edges("h", &[edge("a", "b", "E")])
        .await
        .unwrap();

    fail_history.store(true, Ordering::SeqCst);
    let err = db
        .graph_insert_edges("h", &[edge("a", "c", "E"), edge("a", "d", "E")])
        .await
        .unwrap_err();
    assert!(err.to_string().contains("injected"), "{err}");
    assert_eq!(edge_count(&db, "h").await, 1);
    assert_eq!(out_degree(&db, "h", "a").await, 1);
    assert_eq!(history_rows(&db, "h").await, 1);

    let err = db
        .graph_delete_edges("h", &[edge_id("a", "b", "E")])
        .await
        .unwrap_err();
    assert!(err.to_string().contains("injected"), "{err}");
    assert_eq!(
        edge_count(&db, "h").await,
        1,
        "a failed delete keeps the edge"
    );
    assert_eq!(out_degree(&db, "h", "a").await, 1);
    let versions = history::edge_versions(db.storage(), "h", &edge_id("a", "b", "E").to_string())
        .await
        .unwrap();
    assert_eq!(versions.len(), 1);
    assert_eq!(versions[0].system_to, None, "the version stays current");

    fail_history.store(false, Ordering::SeqCst);
    assert_eq!(
        db.graph_delete_edges("h", &[edge_id("a", "b", "E")])
            .await
            .unwrap(),
        1
    );
    assert_eq!(edge_count(&db, "h").await, 0);
}

/// Two units write one edge. The first fails at its history write, after
/// the second unit runs. The failed unit must not remove the second unit's
/// edge.
///
/// The storage yields inside each history batch, so on one current-thread
/// runtime the second unit runs while the first awaits its history write.
#[tokio::test(flavor = "current_thread")]
async fn a_failed_unit_does_not_revert_a_concurrent_write_to_the_same_edge() {
    let (db, _) = open_faulty("h").await;
    db.storage().fail_next_history.store(true, Ordering::SeqCst);

    let (one, two) = ([edge("a", "b", "E")], [edge("a", "b", "E")]);
    let (first, second) = tokio::join!(
        db.graph_insert_edges("h", &one),
        db.graph_insert_edges("h", &two),
    );
    assert_eq!(
        u8::from(first.is_ok()) + u8::from(second.is_ok()),
        1,
        "one unit fails and one commits: {first:?} {second:?}"
    );
    assert_eq!(edge_count(&db, "h").await, 1, "the committed edge stays");
    assert_eq!(out_degree(&db, "h", "a").await, 1);
    assert_eq!(history_rows(&db, "h").await, 1);
}

/// A reader on another task runs while a unit waits on its durable commit.
/// It sees the edges as they were before the unit until the commit ends.
#[tokio::test]
async fn a_concurrent_reader_sees_no_uncommitted_edge() {
    let (db, _) = open_faulty("h").await;
    db.graph_insert_edges("h", &[edge("a", "x", "E")])
        .await
        .unwrap();

    db.storage()
        .pause_next_history
        .store(true, Ordering::SeqCst);
    let writer = Arc::clone(&db);
    let write = tokio::spawn(async move {
        writer
            .graph_insert_edges("h", &[edge("a", "b", "E"), edge("a", "c", "E")])
            .await
    });
    tokio::time::timeout(
        std::time::Duration::from_secs(5),
        db.storage().history_entered.notified(),
    )
    .await
    .unwrap();
    let reader = Arc::clone(&db);
    let seen = tokio::spawn(async move {
        (
            out_degree(&reader, "h", "a").await,
            edge_count(&reader, "h").await,
        )
    })
    .await
    .unwrap();
    assert_eq!(seen, (1, 1), "the pending unit's edges stay private");
    db.storage().history_release.notify_one();
    assert_eq!(write.await.unwrap().unwrap(), 2);
    assert_eq!(out_degree(&db, "h", "a").await, 3);
    assert_eq!(edge_count(&db, "h").await, 3);
}

#[tokio::test]
async fn valid_time_and_properties_are_stored_in_history() {
    let (db, _) = open_faulty("h").await;
    let mut bounded = edge("a", "b", "E");
    bounded.valid_from_ms = Some(1_000);
    bounded.valid_until_ms = Some(2_000);
    bounded
        .properties
        .insert("weight".into(), Value::Integer(7));
    let mut open_ended = edge("a", "c", "E");
    open_ended.valid_from_ms = Some(-50);
    let defaulted = edge("a", "d", "E");
    db.graph_insert_edges("h", &[bounded, open_ended, defaulted])
        .await
        .unwrap();

    let read = |src: &str, dst: &str| {
        let key = edge_id(src, dst, "E").to_string();
        let db = Arc::clone(&db);
        async move {
            let mut versions = history::edge_versions(db.storage(), "h", &key)
                .await
                .unwrap();
            assert_eq!(versions.len(), 1, "{key}");
            versions.remove(0)
        }
    };

    let b = read("a", "b").await;
    assert_eq!(
        b.valid,
        EdgeValidTime {
            from_ms: 1_000,
            until_ms: 2_000
        }
    );
    let Value::Object(fields) = &b.properties else {
        panic!("history properties must be an object: {:?}", b.properties);
    };
    assert_eq!(fields.get("weight"), Some(&Value::Integer(7)));

    let c = read("a", "c").await;
    assert_eq!(
        c.valid,
        EdgeValidTime {
            from_ms: -50,
            until_ms: i64::MAX
        }
    );

    let d = read("a", "d").await;
    assert_eq!(
        d.valid,
        EdgeValidTime {
            from_ms: i64::MIN,
            until_ms: i64::MAX
        },
        "an unnamed valid time covers all time"
    );
    // The history row carries a nanosecond ordinal, not a millisecond.
    let now_ms = nodedb_types::checked_wall_now_ms().expect("clock past the epoch");
    let written_ms = nodedb_types::ordinal_to_ms(d.system_from);
    assert!(
        (now_ms - written_ms).abs() < 60_000,
        "system_from {} is a nanosecond ordinal of the write",
        d.system_from
    );

    db.graph_delete_edge("h", &edge_id("a", "b", "E"))
        .await
        .unwrap();
    let b = read("a", "b").await;
    let ended = b.system_to.expect("a delete ends the current version");
    assert!(
        ended > b.system_from,
        "the delete's ordinal follows the insert's"
    );
    assert!(
        (now_ms - nodedb_types::ordinal_to_ms(ended)).abs() < 60_000,
        "system_to {ended} is a nanosecond ordinal"
    );
    assert_eq!(b.valid.from_ms, 1_000, "a delete keeps the valid time");
}

#[tokio::test]
async fn valid_until_without_valid_from_is_refused() {
    let (db, _) = open_faulty("h").await;
    let mut until_only = edge("a", "b", "E");
    until_only.valid_until_ms = Some(5);
    let err = db.graph_insert_edges("h", &[until_only]).await.unwrap_err();
    assert_eq!(err.code(), ErrorCode::BAD_REQUEST, "{err}");
    assert_eq!(edge_count(&db, "h").await, 0);
}

/// A plain collection writes no edge history, so it has nowhere to keep a
/// valid time. The edge is refused, never stored without it.
#[tokio::test]
async fn valid_time_on_a_plain_collection_is_refused() {
    let db = open().await;
    let mut timed = edge("a", "b", "E");
    timed.valid_from_ms = Some(1_000);
    let err = db
        .graph_insert_edges("g", &[edge("a", "c", "E"), timed])
        .await
        .unwrap_err();
    assert_eq!(err.code(), ErrorCode::SQL_NOT_ENABLED, "{err}");
    assert_eq!(edge_count(&db, "g").await, 0);
}
