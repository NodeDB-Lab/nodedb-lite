// SPDX-License-Identifier: Apache-2.0

//! A purge drops every engine's state of the collection in one batch. A
//! refused batch leaves all of it, and a reopen keeps the outcome.

use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use nodedb_client::{NodeDb, NodeDbGraph};
use nodedb_types::BoundingBox;
use nodedb_types::Namespace;
use nodedb_types::id::NodeId;
use nodedb_types::text_search::TextSearchParams;
use nodedb_types::timeseries::MetricSample;

use crate::engine::timeseries::engine::prepared::PreparedTimeseriesMutation;
use crate::engine::vector::VectorIndexKey;
use crate::index::key::collection_defs_prefix;
use crate::nodedb::LockExt;
use crate::query::test_storage::{HistoryFaultControl, HistoryFaultStorage};
use crate::storage::engine::StorageEngine;
use crate::{Encryption, LiteConfig, NodeDbLite, PagedbStorageDefault};

type Db = NodeDbLite<HistoryFaultStorage<PagedbStorageDefault>>;

/// The fault mode that refuses the next batch deleting a strict row.
const REFUSE_STRICT_DELETE: u8 = 10;

const PLACES: &str = "places";

async fn open(path: &Path) -> (Arc<Db>, Arc<HistoryFaultControl>) {
    let mode = Arc::new(HistoryFaultControl::default());
    let storage = HistoryFaultStorage {
        inner: PagedbStorageDefault::open(path, Encryption::Plaintext)
            .await
            .expect("open storage"),
        mode: Arc::clone(&mode),
    };
    let db = NodeDbLite::open_with_config(
        storage,
        LiteConfig {
            auto_flush_ms: 0,
            ..LiteConfig::default()
        },
    )
    .await
    .expect("open db");
    (db, mode)
}

async fn sql(db: &Db, statement: &str) {
    db.execute_sql(statement, &[])
        .await
        .unwrap_or_else(|error| panic!("{statement}: {error}"));
}

/// A strict collection with a text, a GEOMETRY and a VECTOR column, a
/// secondary index and two rows; a key-value row, a metric sample and a
/// graph edge under the same name.
async fn seed(db: &Db) {
    sql(
        db,
        "CREATE COLLECTION places \
         (id BIGINT NOT NULL PRIMARY KEY, title TEXT, loc GEOMETRY, emb VECTOR(2)) \
         WITH storage = 'strict'",
    )
    .await;
    sql(db, "CREATE INDEX places_title ON places (title)").await;
    for (id, title, at, emb) in [
        (1, "rust guide", 10.0, "1.0, 0.0"),
        (2, "map", 50.0, "0.0, 1.0"),
    ] {
        sql(
            db,
            &format!(
                "INSERT INTO places (id, title, loc, emb) VALUES ({id}, '{title}', \
                 '{{\"type\":\"Point\",\"coordinates\":[{at:.1},{at:.1}]}}', ARRAY[{emb}])"
            ),
        )
        .await;
    }
    db.kv_put(PLACES, "k", b"v").await.expect("kv_put");
    let guard = db.fts_state.admit_mutation().await.expect("admission");
    let mut metric =
        PreparedTimeseriesMutation::prepare(Arc::clone(&db.timeseries), &db.fts_state.commits)
            .await
            .expect("metric lease");
    metric.candidate.ingest_metric(
        PLACES,
        "cpu",
        vec![("host".into(), "a".into())],
        MetricSample {
            timestamp_ms: 1_000,
            value: 1.0,
        },
    );
    metric
        .commit(
            Arc::clone(&db.storage),
            Arc::clone(&db.fts_state.commits),
            Vec::new(),
            Arc::clone(&db.query_engine.governor),
            Some(guard.permit()),
        )
        .await
        .expect("metric commit");
    guard
        .finish(Ok::<(), crate::error::LiteError>(()))
        .expect("admission ends");
    db.graph_insert_edge(
        PLACES,
        &NodeId::from_validated("a".to_owned()),
        &NodeId::from_validated("b".to_owned()),
        "E",
        None,
    )
    .await
    .expect("edge");
    db.flush().await.expect("flush");
}

/// What each engine holds of `places`.
#[derive(Debug, PartialEq, Eq)]
struct Held {
    strict: bool,
    rows: usize,
    spatial: usize,
    vectors: usize,
    text: usize,
    stored_defs: usize,
    kv: bool,
    metric: bool,
    csr: bool,
}

async fn held(db: &Db) -> Held {
    let strict = db.strict.schema(PLACES).is_some();
    let rows = if strict {
        db.execute_sql("SELECT id FROM places", &[])
            .await
            .expect("select")
            .rows
            .len()
    } else {
        0
    };
    let spatial = {
        let spatial = db.spatial.lock_or_recover();
        let bbox = BoundingBox::new(-180.0, -90.0, 180.0, 90.0);
        spatial.search(PLACES, "loc", &bbox).len()
    };
    let vectors = db
        .vector_state
        .hnsw_indices
        .lock_or_recover()
        .get(&VectorIndexKey::new(PLACES, "emb"))
        .map_or(0, |index| index.live_count());
    let text = db
        .text_search(PLACES, "", "rust", 10, TextSearchParams::default(), None)
        .await
        .map_or(0, |hits| hits.len());
    let stored_defs = db
        .storage
        .scan_prefix(Namespace::Meta, &collection_defs_prefix(PLACES))
        .await
        .expect("scan")
        .len();
    Held {
        strict,
        rows,
        spatial,
        vectors,
        text,
        stored_defs,
        kv: db.kv_get(PLACES, "k").await.expect("kv_get").is_some(),
        metric: db.timeseries.lock_or_recover().holds_collection(PLACES),
        csr: db.csr.lock_or_recover().contains_key(PLACES),
    }
}

const WHOLE: Held = Held {
    strict: true,
    rows: 2,
    spatial: 2,
    vectors: 2,
    text: 1,
    stored_defs: 1,
    kv: true,
    metric: true,
    csr: true,
};

const GONE: Held = Held {
    strict: false,
    rows: 0,
    spatial: 0,
    vectors: 0,
    text: 0,
    stored_defs: 0,
    kv: false,
    metric: false,
    csr: false,
};

#[tokio::test(flavor = "multi_thread")]
async fn a_refused_purge_leaves_every_engine_whole() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("refused.pagedb");
    {
        let (db, mode) = open(&path).await;
        seed(&db).await;
        assert_eq!(held(&db).await, WHOLE);

        mode.store(REFUSE_STRICT_DELETE, Ordering::SeqCst);
        db.query_engine
            .purge_collection_local(PLACES)
            .await
            .expect_err("the refused batch fails the purge");
        assert_eq!(held(&db).await, WHOLE, "a refused purge changes nothing");
        db.shutdown().await;
    }
    let (db, _) = open(&path).await;
    assert_eq!(
        held(&db).await,
        WHOLE,
        "the reopen finds the collection whole"
    );
    db.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_purge_drops_every_engine_and_survives_a_reopen() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("purged.pagedb");
    {
        let (db, _) = open(&path).await;
        seed(&db).await;
        assert_eq!(held(&db).await, WHOLE);
        db.query_engine
            .purge_collection_local(PLACES)
            .await
            .expect("purge");
        assert_eq!(held(&db).await, GONE, "the purge leaves nothing");
        db.query_engine
            .purge_collection_local(PLACES)
            .await
            .expect("a repeated purge");
        db.shutdown().await;
    }
    let (db, _) = open(&path).await;
    let reopened = held(&db).await;
    // The edge documents live under their own collection, which the
    // owning database drops, so a reopen rebuilds the CSR from them.
    assert_eq!(
        Held {
            csr: false,
            ..reopened
        },
        GONE,
        "the reopen finds nothing"
    );
    db.shutdown().await;
}
