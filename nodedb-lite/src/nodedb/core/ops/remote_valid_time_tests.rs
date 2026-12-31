// SPDX-License-Identifier: Apache-2.0

//! An inbound Origin change lands in history at the valid interval Origin
//! stored for the row, and queues nothing back to Origin.

use std::sync::Arc;

use nodedb_client::NodeDb;
use nodedb_types::sync::wire::RowValidInterval;

use crate::engine::crdt::CrdtEngine;
use crate::nodedb::NodeDbLite;
use crate::storage::pagedb_storage::PagedbStorageMem;
use crate::sync::RemoteRow;
use crate::sync::shape_snapshot::{ShapeRowScope, decode_snapshot_rows};

const BITEMPORAL: &str = "CREATE COLLECTION docs WITH (crdt=true, bitemporal=true)";

async fn open_db() -> Arc<NodeDbLite<PagedbStorageMem>> {
    let storage = PagedbStorageMem::open_in_memory()
        .await
        .expect("open in-memory storage");
    let db = NodeDbLite::open(storage).await.expect("open NodeDbLite");
    db.execute_sql(BITEMPORAL, &[]).await.expect("collection");
    db
}

fn row(value: &str) -> Vec<u8> {
    nodedb_types::json_to_msgpack(&serde_json::json!({ "v": value })).expect("encode row")
}

fn interval(id: &str, from: i64, until: i64) -> RowValidInterval {
    RowValidInterval {
        document_id: id.to_owned(),
        valid_from_ms: from,
        valid_until_ms: until,
    }
}

/// Whether `id` reads as valid at `at`.
async fn valid_at(db: &NodeDbLite<PagedbStorageMem>, id: &str, at: i64) -> bool {
    db.document_get_as_of("docs", id, None, Some(at))
        .await
        .expect("valid-time read")
        .is_some()
}

/// The rows `SELECT ... AS OF VALID TIME at` reads from `docs`.
async fn sql_rows_valid_at(db: &NodeDbLite<PagedbStorageMem>, at: i64) -> usize {
    db.execute_sql(&format!("SELECT v FROM docs AS OF VALID TIME {at}"), &[])
        .await
        .expect("valid-time SELECT")
        .rows
        .len()
}

/// The interval a row push names reaches history. The row reads at 150 and
/// not at 250. A row valid for all time reads at 0.
#[tokio::test]
async fn a_pushed_row_lands_at_its_named_interval() {
    let db = open_db().await;
    let body = row("pushed");
    db.apply_remote_row(
        "docs",
        "p1",
        RemoteRow::Upsert {
            payload: &body,
            valid_from_ms: 100,
            valid_until_ms: 200,
            crdt_bytes: None,
        },
    )
    .await
    .expect("apply row");
    assert!(valid_at(&db, "p1", 150).await);
    assert!(!valid_at(&db, "p1", 250).await);
    assert_eq!(sql_rows_valid_at(&db, 150).await, 1);
    assert_eq!(sql_rows_valid_at(&db, 250).await, 0);

    db.apply_remote_row("docs", "always", RemoteRow::all_time(&row("always")))
        .await
        .expect("apply row");
    assert!(valid_at(&db, "always", 0).await);
    assert_eq!(sql_rows_valid_at(&db, 0).await, 1);
    assert!(db.pending_crdt_deltas().expect("pending").is_empty());
}

/// A push that moves only the interval of an unchanged row still versions
/// it, so the row reads at its new interval.
#[tokio::test]
async fn a_moved_interval_versions_an_unchanged_row() {
    let db = open_db().await;
    let body = row("same");
    for (from, until) in [(100, 200), (300, 400)] {
        db.apply_remote_row(
            "docs",
            "p1",
            RemoteRow::Upsert {
                payload: &body,
                valid_from_ms: from,
                valid_until_ms: until,
                crdt_bytes: None,
            },
        )
        .await
        .expect("apply row");
    }
    assert!(valid_at(&db, "p1", 350).await);
    assert!(!valid_at(&db, "p1", 150).await);
}

/// A snapshot row lands at the interval its envelope names.
#[tokio::test]
async fn a_snapshot_row_lands_at_its_named_interval() {
    let db = open_db().await;
    let rows = decode_snapshot_rows(
        &nodedb_types::json_to_msgpack(&serde_json::json!([
            {
                "id": "s1",
                "data": { "v": "snap" },
                "valid_from_ms": 100,
                "valid_until_ms": 200,
            },
            {
                "id": "s2",
                "data": { "v": "snap" },
                "valid_from_ms": i64::MIN,
                "valid_until_ms": i64::MAX,
            }
        ]))
        .expect("encode snapshot"),
    )
    .expect("decode snapshot");
    db.apply_shape_snapshot_rows("docs", rows, &ShapeRowScope::whole_collection())
        .await
        .expect("apply snapshot");

    assert!(valid_at(&db, "s1", 150).await);
    assert!(!valid_at(&db, "s1", 250).await);
    assert!(valid_at(&db, "s2", 0).await);
    assert!(db.pending_crdt_deltas().expect("pending").is_empty());
}

/// A peer delta applied through the CRDT apply operation lands at the
/// interval the peer's write names. A change that names no bound keeps the
/// stored interval.
#[tokio::test]
async fn a_peer_delta_lands_at_its_named_interval() {
    use crate::query::crdt_ops::write::{PeerDelta, handle_apply};
    use nodedb_physical::physical_plan::ValidTimeChange;

    let db = open_db().await;
    let mut peer = CrdtEngine::new(43).expect("peer engine");
    let mut apply = |value: &str, mutation_id: u64, valid_time: ValidTimeChange| {
        peer.upsert(
            "docs",
            "c1",
            &[("v", loro::LoroValue::String(value.into()))],
        )
        .expect("peer upsert");
        let delta = peer
            .pending_deltas()
            .last()
            .expect("peer delta")
            .delta_bytes
            .clone();
        (delta, mutation_id, valid_time)
    };
    let bounded = ValidTimeChange {
        from_ms: Some(100),
        until_ms: Some(200),
    };
    for (delta, mutation_id, valid_time) in [
        apply("one", 1, bounded),
        apply("two", 2, ValidTimeChange::default()),
    ] {
        handle_apply(
            &db.query_engine,
            PeerDelta {
                collection: "docs",
                document_id: "c1",
                delta: &delta,
                mutation_id,
                valid_time,
            },
        )
        .await
        .expect("apply peer delta");
        assert!(valid_at(&db, "c1", 150).await);
        assert!(!valid_at(&db, "c1", 250).await);
    }
    assert!(db.pending_crdt_deltas().expect("pending").is_empty());
}

/// A delta that writes two rows lands each at its own named interval. A
/// delta that names no interval for a row it writes live is refused.
#[tokio::test]
async fn a_delta_lands_each_row_at_its_own_interval() {
    let db = open_db().await;
    let mut origin = CrdtEngine::new(42).expect("origin engine");
    for id in ["d1", "d2"] {
        origin
            .upsert("docs", id, &[("v", loro::LoroValue::String(id.into()))])
            .expect("origin upsert");
    }
    let deltas: Vec<Vec<u8>> = origin
        .pending_deltas()
        .iter()
        .map(|delta| delta.delta_bytes.clone())
        .collect();
    let named = [interval("d1", 100, 200), interval("d2", 300, 400)];
    for delta in &deltas {
        db.import_remote_deltas("docs", delta, &named)
            .await
            .expect("import delta");
    }
    assert!(valid_at(&db, "d1", 150).await);
    assert!(!valid_at(&db, "d1", 250).await);
    assert!(valid_at(&db, "d2", 350).await);
    assert!(!valid_at(&db, "d2", 150).await);
    assert!(db.pending_crdt_deltas().expect("pending").is_empty());

    origin
        .upsert("docs", "d3", &[("v", loro::LoroValue::String("d3".into()))])
        .expect("origin upsert");
    let unnamed = origin
        .pending_deltas()
        .last()
        .expect("origin delta")
        .delta_bytes
        .clone();
    db.import_remote_deltas("docs", &unnamed, &named)
        .await
        .expect_err("a live row with no named interval is refused");
}
