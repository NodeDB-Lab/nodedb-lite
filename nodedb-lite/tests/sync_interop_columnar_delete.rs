// SPDX-License-Identifier: Apache-2.0

//! Columnar deletes and truncates on Lite reach a real Origin through
//! `ColumnarDelete` (0xB0).
//!
//! - A key delete removes that row on Origin.
//! - A composite-key delete removes only the row it names.
//! - A truncate empties the collection on Origin, and later inserts still
//!   arrive.
//! - A truncate that erases a bitemporal collection's history reaches Origin
//!   as the trust superuser, which holds `Admin`.
//! - Writes made offline replay in order: insert, delete, and re-insert of
//!   one key leave the final row on Origin.
//!
//! A key of the wrong shape cannot be produced through Lite's public API.
//! The trust identity holds every grant, and Lite announces each collection
//! before its first write, so no refusal for a missing grant or a missing
//! collection can be produced here either. The unit tests in
//! `sync::transport::push` cover the `Rejected` ACK path.
//!
//! ## How to run
//!
//! Build the Origin binary first:
//! ```text
//! cd <project-root>/nodedb && cargo build -p nodedb
//! ```
//! Then run from the nodedb-lite workspace root:
//! ```text
//! cargo nextest run -p nodedb-lite --test sync_interop_columnar_delete
//! ```
//!
//! The `binary(/sync_interop/)` filter in `.config/nextest.toml` puts the
//! test in the serialized `heavy` group.

#![cfg(feature = "sync")]

pub mod common;

use std::collections::BTreeSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use nodedb_client::NodeDb;
use nodedb_lite::engine::columnar::TruncateEnd;
use nodedb_lite::sync::{CompensationEvent, SyncClient, SyncConfig, SyncState, run_sync_loop};
use nodedb_lite::{NodeDbLite, PagedbStorageMem};
use tokio_postgres::Row;

use common::origin::{ORIGIN_WS, OriginServer};
use common::sql::{OriginPgwire, open_lite};

/// How long a write may take to reach Origin.
const SYNC_DEADLINE: Duration = Duration::from_secs(10);

type Lite = Arc<NodeDbLite<PagedbStorageMem>>;

/// A columnar collection keyed by `id`. The DDL is valid on both sides.
fn create_single(name: &str) -> String {
    format!("CREATE COLLECTION {name} (id BIGINT PRIMARY KEY, label TEXT) WITH (engine='columnar')")
}

/// A columnar collection keyed by `(region, id)`. The DDL is valid on both
/// sides.
fn create_composite(name: &str) -> String {
    format!(
        "CREATE COLLECTION {name} (region TEXT PRIMARY KEY, id INT PRIMARY KEY, x INT) \
         WITH (engine='columnar')"
    )
}

/// Run one statement on Lite and panic with the statement on error.
async fn lite_sql(lite: &Lite, sql: &str) {
    lite.execute_sql(sql, &[])
        .await
        .unwrap_or_else(|e| panic!("Lite {sql}: {e}"));
}

/// Run the sync loop for `lite` and wait until it is connected.
async fn start_sync(lite: &Lite) -> Arc<SyncClient> {
    let client = Arc::new(SyncClient::new(
        SyncConfig::new(ORIGIN_WS, "").with_trust_mode(true),
    ));
    let delegate = Arc::clone(lite) as Arc<dyn nodedb_lite::sync::SyncDelegate>;
    let loop_client = Arc::clone(&client);
    tokio::spawn(async move {
        run_sync_loop(loop_client, delegate).await;
    });
    let deadline = tokio::time::Instant::now() + SYNC_DEADLINE;
    while client.state().await != SyncState::Connected {
        assert!(
            tokio::time::Instant::now() < deadline,
            "sync connection did not establish within {SYNC_DEADLINE:?}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    client
}

/// One cell as text. Origin answers integers as `int8` or `int4` and text
/// as `text`.
fn cell(row: &Row, idx: usize) -> String {
    if let Ok(v) = row.try_get::<_, i64>(idx) {
        return v.to_string();
    }
    if let Ok(v) = row.try_get::<_, i32>(idx) {
        return v.to_string();
    }
    row.try_get::<_, String>(idx)
        .unwrap_or_else(|e| panic!("column {idx} is not an integer or text: {e}"))
}

/// Every row as its cells joined by tabs.
fn texts(rows: &[Row]) -> BTreeSet<String> {
    rows.iter()
        .map(|row| {
            (0..row.len())
                .map(|idx| cell(row, idx))
                .collect::<Vec<_>>()
                .join("\t")
        })
        .collect()
}

/// Poll Origin until `sql` answers exactly `expected`, or panic at the
/// deadline with the last answer. A query error counts as no answer yet.
async fn await_origin_rows(pg: &OriginPgwire, sql: &str, expected: &[&str]) {
    let expected: BTreeSet<String> = expected.iter().map(|row| row.to_string()).collect();
    let deadline = tokio::time::Instant::now() + SYNC_DEADLINE;
    loop {
        let last = match pg.try_query(sql).await {
            Ok(rows) => {
                let seen = texts(&rows);
                if seen == expected {
                    return;
                }
                format!("{seen:?}")
            }
            Err(e) => format!("query error: {e}"),
        };
        assert!(
            tokio::time::Instant::now() < deadline,
            "Origin did not reach {expected:?} for `{sql}` within {SYNC_DEADLINE:?}; last: {last}"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

/// Spawn Origin and create `ddl` on both sides. `None` when the Origin
/// binary is unavailable.
async fn setup(ddl: &str) -> Option<(OriginServer, OriginPgwire, Lite)> {
    let Some(origin) = OriginServer::try_spawn_with_pgwire() else {
        eprintln!("SKIP: Origin binary unavailable (set NODEDB_BIN or run via `cargo nextest`)");
        return None;
    };
    let pg = OriginPgwire::connect().await;
    pg.execute(ddl).await;
    let lite = open_lite().await;
    lite_sql(&lite, ddl).await;
    Some((origin, pg, lite))
}

#[tokio::test]
async fn key_delete_removes_the_row_on_origin() {
    let Some((_origin, pg, lite)) = setup(&create_single("cdel_single")).await else {
        return;
    };
    let _sync = start_sync(&lite).await;
    for i in 1..=3 {
        lite_sql(
            &lite,
            &format!("INSERT INTO cdel_single (id, label) VALUES ({i}, 'row-{i}')"),
        )
        .await;
    }
    await_origin_rows(&pg, "SELECT id FROM cdel_single", &["1", "2", "3"]).await;

    lite_sql(&lite, "DELETE FROM cdel_single WHERE id = 2").await;
    await_origin_rows(&pg, "SELECT id FROM cdel_single", &["1", "3"]).await;

    pg.execute("DROP COLLECTION cdel_single").await;
}

#[tokio::test]
async fn composite_key_delete_removes_only_the_named_row_on_origin() {
    let Some((_origin, pg, lite)) = setup(&create_composite("cdel_composite")).await else {
        return;
    };
    let _sync = start_sync(&lite).await;
    lite_sql(
        &lite,
        "INSERT INTO cdel_composite (region, id, x) VALUES \
         ('eu', 1, 10), ('eu', 2, 20), ('us', 1, 11)",
    )
    .await;
    let select = "SELECT region, id FROM cdel_composite";
    await_origin_rows(&pg, select, &["eu\t1", "eu\t2", "us\t1"]).await;

    lite_sql(
        &lite,
        "DELETE FROM cdel_composite WHERE region = 'eu' AND id = 1",
    )
    .await;
    await_origin_rows(&pg, select, &["eu\t2", "us\t1"]).await;

    pg.execute("DROP COLLECTION cdel_composite").await;
}

#[tokio::test]
async fn truncate_empties_origin_and_later_inserts_still_arrive() {
    let Some((_origin, pg, lite)) = setup(&create_single("cdel_truncate")).await else {
        return;
    };
    let _sync = start_sync(&lite).await;
    for i in 1..=3 {
        lite_sql(
            &lite,
            &format!("INSERT INTO cdel_truncate (id, label) VALUES ({i}, 'row-{i}')"),
        )
        .await;
    }
    let select = "SELECT id FROM cdel_truncate";
    await_origin_rows(&pg, select, &["1", "2", "3"]).await;

    lite_sql(&lite, "TRUNCATE cdel_truncate").await;
    await_origin_rows(&pg, select, &[]).await;

    lite_sql(
        &lite,
        "INSERT INTO cdel_truncate (id, label) VALUES (4, 'after')",
    )
    .await;
    await_origin_rows(&pg, select, &["4"]).await;

    pg.execute("DROP COLLECTION cdel_truncate").await;
}

/// The harness syncs as Origin's trust superuser, which holds `Admin`. So
/// Origin applies a truncate that erases a bitemporal collection's history,
/// and later inserts still arrive. No refusal reaches the application.
#[tokio::test]
async fn erasing_truncate_as_superuser_empties_origin() {
    let ddl = "CREATE COLLECTION cdel_erase (id BIGINT PRIMARY KEY, label TEXT) \
               WITH (engine='columnar', bitemporal=true)";
    let Some((_origin, pg, lite)) = setup(ddl).await else {
        return;
    };
    let sync = start_sync(&lite).await;
    let refusals = Arc::new(AtomicUsize::new(0));
    let counted = Arc::clone(&refusals);
    sync.set_compensation_handler(Arc::new(move |_: CompensationEvent| {
        counted.fetch_add(1, Ordering::SeqCst);
    }));
    for i in 1..=3 {
        lite_sql(
            &lite,
            &format!("INSERT INTO cdel_erase (id, label) VALUES ({i}, 'row-{i}')"),
        )
        .await;
    }
    let select = "SELECT id FROM cdel_erase";
    await_origin_rows(&pg, select, &["1", "2", "3"]).await;

    lite.columnar_engine()
        .truncate("cdel_erase", TruncateEnd::Erase)
        .await
        .unwrap_or_else(|e| panic!("Lite erasing truncate: {e}"));
    await_origin_rows(&pg, select, &[]).await;

    lite_sql(
        &lite,
        "INSERT INTO cdel_erase (id, label) VALUES (4, 'after')",
    )
    .await;
    await_origin_rows(&pg, select, &["4"]).await;
    assert_eq!(refusals.load(Ordering::SeqCst), 0);

    pg.execute("DROP COLLECTION cdel_erase").await;
}

#[tokio::test]
async fn offline_insert_delete_reinsert_leaves_the_final_row_on_origin() {
    let Some((_origin, pg, lite)) = setup(&create_single("cdel_offline")).await else {
        return;
    };
    lite_sql(
        &lite,
        "INSERT INTO cdel_offline (id, label) VALUES (7, 'first')",
    )
    .await;
    lite_sql(&lite, "DELETE FROM cdel_offline WHERE id = 7").await;
    lite_sql(
        &lite,
        "INSERT INTO cdel_offline (id, label) VALUES (7, 'final')",
    )
    .await;

    let _sync = start_sync(&lite).await;
    await_origin_rows(&pg, "SELECT id, label FROM cdel_offline", &["7\tfinal"]).await;

    pg.execute("DROP COLLECTION cdel_offline").await;
}
