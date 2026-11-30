// SPDX-License-Identifier: Apache-2.0

//! List edits, version restores and local snapshot imports commit before
//! the live document changes.

use nodedb_client::NodeDb;
use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::Ordering;

use loro::LoroValue;
use nodedb_physical::physical_plan::CrdtWriteVerb;
use nodedb_types::Namespace;

use super::*;
use crate::engine::document::history::key::{doc_prefix, parse_sys_from};
use crate::engine::fts::manager::CutScope;
use crate::query::crdt_ops::doc_row::handle_doc_upsert;
use crate::query::crdt_ops::version::handle_restore_to_version;
use crate::query::crdt_ops::write::handle_import_snapshot;
use crate::query::test_storage::{HistoryFaultControl, HistoryFaultStorage};
use crate::{LiteConfig, NodeDbLite, PagedbStorageMem};

/// One write this file checks.
#[derive(Clone, Copy, Debug)]
enum Op {
    Insert,
    Delete,
    Move,
    Restore,
    Import,
}

const OPS: [Op; 5] = [Op::Insert, Op::Delete, Op::Move, Op::Restore, Op::Import];

impl Op {
    /// The row the write changes.
    fn row(self) -> &'static str {
        match self {
            Self::Import => "q",
            _ => "p",
        }
    }
}

/// A bitemporal CRDT collection `docs` with row `p`: title `second` and
/// blocks `b0`, `b1`. `version` names the row with title `first`.
/// `snapshot` is an update this device wrote that adds row `q`.
struct Fixture {
    db: Arc<NodeDbLite<HistoryFaultStorage>>,
    mode: Arc<HistoryFaultControl>,
    version: String,
    snapshot: Vec<u8>,
}

fn fields(pairs: &[(&str, &str)]) -> HashMap<String, Value> {
    pairs
        .iter()
        .map(|(name, value)| ((*name).to_owned(), Value::String((*value).into())))
        .collect()
}

async fn fixture() -> Fixture {
    let mode = Arc::new(HistoryFaultControl::default());
    let storage = HistoryFaultStorage {
        inner: PagedbStorageMem::open_in_memory().await.expect("storage"),
        mode: mode.clone(),
    };
    let db = NodeDbLite::open_with_config(
        storage,
        LiteConfig {
            auto_flush_ms: 0,
            sync_enabled: true,
            ..LiteConfig::default()
        },
    )
    .await
    .expect("open");
    db.execute_sql(
        "CREATE COLLECTION docs WITH (crdt=true, bitemporal=true)",
        &[],
    )
    .await
    .expect("collection");
    let engine = &db.query_engine;
    let first = fields(&[("title", "first")]);
    handle_doc_upsert(
        engine,
        "docs",
        "p",
        &first,
        false,
        CrdtWriteVerb::Insert,
        None,
    )
    .await
    .expect("insert");
    for (index, block) in ["b0", "b1"].into_iter().enumerate() {
        handle_list_insert(
            engine,
            "docs",
            "p",
            "blocks",
            index,
            &fields(&[("t", block)]),
        )
        .await
        .expect("block");
    }
    let version = {
        let crdt = engine.crdt.lock().expect("crdt");
        let vv = crdt.state("docs").expect("state").oplog_version_vector();
        let map: BTreeMap<String, i64> = vv
            .iter()
            .map(|(peer, counter)| (format!("{peer:016x}"), i64::from(*counter)))
            .collect();
        sonic_rs::to_string(&map).expect("version JSON")
    };
    let second = fields(&[("title", "second")]);
    handle_doc_upsert(
        engine,
        "docs",
        "p",
        &second,
        true,
        CrdtWriteVerb::Update,
        None,
    )
    .await
    .expect("update");
    let mut writer = crate::engine::crdt::CrdtEngine::new(4242).expect("writer");
    writer
        .upsert("docs", "q", &[("title", LoroValue::from("imported"))])
        .expect("writer row");
    let snapshot = writer.export_snapshot("docs").expect("snapshot");
    Fixture {
        db,
        mode,
        version,
        snapshot,
    }
}

async fn run(fixture: &Fixture, op: Op) -> Result<QueryResult, LiteError> {
    let engine = &fixture.db.query_engine;
    match op {
        Op::Insert => {
            handle_list_insert(engine, "docs", "p", "blocks", 2, &fields(&[("t", "b2")])).await
        }
        Op::Delete => handle_list_delete(engine, "docs", "p", "blocks", 0).await,
        Op::Move => handle_list_move(engine, "docs", "p", "blocks", 0, 1).await,
        Op::Restore => handle_restore_to_version(engine, "docs", "p", &fixture.version).await,
        Op::Import => handle_import_snapshot(engine, "docs", &fixture.snapshot).await,
    }
}

fn row(fixture: &Fixture, id: &str) -> Option<LoroValue> {
    fixture
        .db
        .query_engine
        .crdt
        .lock()
        .expect("crdt")
        .read_document("docs", id)
}

fn pending(fixture: &Fixture) -> Vec<u64> {
    fixture
        .db
        .pending_crdt_deltas()
        .expect("pending")
        .into_iter()
        .map(|delta| delta.mutation_id)
        .collect()
}

async fn versions(fixture: &Fixture, id: &str) -> Vec<i64> {
    fixture
        .db
        .storage
        .scan_prefix(Namespace::DocumentHistory, &doc_prefix("docs", id))
        .await
        .expect("history scan")
        .into_iter()
        .map(|(key, _)| parse_sys_from(&key).expect("ordinal"))
        .collect()
}

fn text_found(fixture: &Fixture, at: i64, term: &str) -> bool {
    let allowed = HashSet::from(["p".to_string()]);
    let params = nodedb_types::text_search::TextSearchParams::default();
    !fixture
        .db
        .query_engine
        .fts_state
        .manager
        .lock()
        .expect("text manager")
        .search_at(
            "docs",
            "",
            term,
            10,
            CutScope {
                params: &params,
                allowed: Some(&allowed),
                at,
            },
        )
        .expect("text search")
        .is_empty()
}

#[tokio::test]
async fn a_concurrent_reader_sees_no_write_before_its_commit() {
    for op in OPS {
        let fixture = fixture().await;
        let before = row(&fixture, op.row());
        let queued = pending(&fixture);
        fixture.mode.store(2, Ordering::SeqCst);
        let mut write = Box::pin(run(&fixture, op));
        tokio::select! {
            _ = fixture.mode.entered() => {}
            result = &mut write => panic!("{op:?} completed before its commit paused: {result:?}"),
        }
        assert_eq!(
            row(&fixture, op.row()),
            before,
            "{op:?} reader before commit"
        );
        assert_eq!(pending(&fixture), queued, "{op:?} queue before commit");
        fixture.mode.resume();
        write
            .await
            .unwrap_or_else(|error| panic!("{op:?}: {error}"));
        assert_ne!(row(&fixture, op.row()), before, "{op:?} after commit");
        fixture.db.shutdown().await;
    }
}

#[tokio::test]
async fn a_failed_commit_leaves_the_document_queue_and_history_unchanged() {
    for op in OPS {
        let fixture = fixture().await;
        let before = row(&fixture, op.row());
        let queued = pending(&fixture);
        let history = versions(&fixture, op.row()).await;
        fixture.mode.store(1, Ordering::SeqCst);
        let error = run(&fixture, op).await.expect_err("injected commit error");
        assert!(
            error
                .to_string()
                .contains("injected document history write error"),
            "{op:?}: {error}"
        );
        fixture.mode.store(0, Ordering::SeqCst);
        assert_eq!(row(&fixture, op.row()), before, "{op:?} document");
        assert_eq!(pending(&fixture), queued, "{op:?} queue");
        assert_eq!(
            versions(&fixture, op.row()).await,
            history,
            "{op:?} history"
        );
        run(&fixture, op)
            .await
            .unwrap_or_else(|error| panic!("{op:?} retry: {error}"));
        assert_ne!(row(&fixture, op.row()), before, "{op:?} retry");
        fixture.db.shutdown().await;
    }
}

#[tokio::test]
async fn a_restore_stamps_its_text_with_its_ordinal_and_returns_its_queued_delta() {
    let fixture = fixture().await;
    let result = run(&fixture, Op::Restore).await.expect("restore");
    let history = versions(&fixture, "p").await;
    let restored = *history.last().expect("restore version");
    assert!(!text_found(&fixture, restored - 1, "first"));
    assert!(text_found(&fixture, restored, "first"));
    assert!(text_found(&fixture, restored - 1, "second"));
    assert!(!text_found(&fixture, restored, "second"));
    assert_eq!(
        row(&fixture, "p").as_ref().and_then(|row| match row {
            LoroValue::Map(fields) => fields.get("title").cloned(),
            _ => None,
        }),
        Some(LoroValue::from("first"))
    );
    let queued = fixture.db.pending_crdt_deltas().expect("pending");
    let delta = queued.last().expect("restore delta");
    assert_eq!(delta.document_id, "p");
    assert_eq!(
        result.rows,
        vec![vec![Value::Bytes(delta.delta_bytes.clone())]]
    );
    fixture.db.shutdown().await;
}
