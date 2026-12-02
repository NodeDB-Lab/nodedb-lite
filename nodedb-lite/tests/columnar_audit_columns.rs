// SPDX-License-Identifier: Apache-2.0

//! A bitemporal columnar collection owns `_ts_system`, `_ts_valid_from` and
//! `_ts_valid_until` as its first three columns. A row with no valid bounds
//! stores `[i64::MIN, i64::MAX)`. `SELECT *` returns the three columns.

use std::sync::Arc;

use nodedb_client::NodeDb;
use nodedb_lite::{NodeDbLite, PagedbStorageMem};
use nodedb_types::result::QueryResult;
use nodedb_types::value::Value;

const AUDIT: [&str; 3] = ["_ts_system", "_ts_valid_from", "_ts_valid_until"];

async fn open(create: &str) -> Arc<NodeDbLite<PagedbStorageMem>> {
    let storage = PagedbStorageMem::open_in_memory().await.expect("storage");
    let db = NodeDbLite::open(storage).await.expect("open");
    sql(&db, create).await;
    db
}

async fn sql(db: &NodeDbLite<PagedbStorageMem>, query: &str) -> QueryResult {
    db.execute_sql(query, &[])
        .await
        .unwrap_or_else(|e| panic!("{query}: {e}"))
}

fn cell<'r>(result: &'r QueryResult, row: &'r [Value], column: &str) -> &'r Value {
    let index = result
        .columns
        .iter()
        .position(|c| c == column)
        .unwrap_or_else(|| panic!("column {column} missing from {:?}", result.columns));
    &row[index]
}

/// The ids valid at `at`, sorted.
async fn ids_at(db: &NodeDbLite<PagedbStorageMem>, at: i64) -> Vec<i64> {
    let result = sql(db, &format!("SELECT id FROM r AS OF VALID TIME {at}")).await;
    let mut ids: Vec<i64> = result
        .rows
        .iter()
        .map(|row| row[0].as_i64().expect("integer id"))
        .collect();
    ids.sort_unstable();
    ids
}

#[tokio::test]
async fn select_star_returns_the_audit_columns_first() {
    let db = open(
        "CREATE COLLECTION r (id BIGINT PRIMARY KEY, v BIGINT) \
         WITH (engine='columnar', bitemporal=true)",
    )
    .await;
    sql(&db, "INSERT INTO r (id, v) VALUES (1, 10)").await;
    let result = sql(&db, "SELECT * FROM r").await;
    assert_eq!(&result.columns[..3], &AUDIT);
    let row = &result.rows[0];
    // `_ts_system` reads as epoch milliseconds, as on Origin.
    let now_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("clock after epoch")
        .as_millis() as i64;
    let system_ms = cell(&result, row, "_ts_system").as_i64().expect("integer");
    assert!(
        (now_ms - 60_000..=now_ms + 60_000).contains(&system_ms),
        "_ts_system {system_ms} is not epoch ms near {now_ms}"
    );
    assert_eq!(
        cell(&result, row, "_ts_valid_from"),
        &Value::Integer(i64::MIN)
    );
    assert_eq!(
        cell(&result, row, "_ts_valid_until"),
        &Value::Integer(i64::MAX)
    );
}

#[tokio::test]
async fn named_bounds_are_stored_and_filter_valid_time_reads() {
    let db = open(
        "CREATE COLLECTION r (id BIGINT PRIMARY KEY, v BIGINT) \
         WITH (engine='columnar', bitemporal=true)",
    )
    .await;
    sql(
        &db,
        "INSERT INTO r (id, v, _ts_valid_from, _ts_valid_until) VALUES (1, 10, 100, 200)",
    )
    .await;
    sql(
        &db,
        "INSERT INTO r (id, v, _ts_valid_from) VALUES (2, 20, 150)",
    )
    .await;
    sql(&db, "INSERT INTO r (id, v) VALUES (3, 30)").await;

    let result = sql(&db, "SELECT id, _ts_valid_from, _ts_valid_until FROM r").await;
    let mut stored: Vec<(i64, i64, i64)> = result
        .rows
        .iter()
        .map(|row| {
            (
                row[0].as_i64().unwrap(),
                row[1].as_i64().unwrap(),
                row[2].as_i64().unwrap(),
            )
        })
        .collect();
    stored.sort_unstable();
    assert_eq!(
        stored,
        vec![(1, 100, 200), (2, 150, i64::MAX), (3, i64::MIN, i64::MAX)]
    );

    assert_eq!(ids_at(&db, 50).await, vec![3]);
    assert_eq!(ids_at(&db, 100).await, vec![1, 3]);
    assert_eq!(ids_at(&db, 199).await, vec![1, 2, 3]);
    assert_eq!(ids_at(&db, 200).await, vec![2, 3]);
}

/// A declared column of a reserved name is replaced, so the triple appears once.
#[tokio::test]
async fn a_declared_reserved_column_is_replaced() {
    let db = open(
        "CREATE COLLECTION r (id BIGINT PRIMARY KEY, _ts_valid_from TEXT, v BIGINT) \
         WITH (engine='columnar', bitemporal=true)",
    )
    .await;
    sql(&db, "INSERT INTO r (id, v) VALUES (1, 10)").await;
    let result = sql(&db, "SELECT * FROM r").await;
    for name in AUDIT {
        assert_eq!(
            result.columns.iter().filter(|c| *c == name).count(),
            1,
            "{name} in {:?}",
            result.columns
        );
    }
    assert_eq!(
        cell(&result, &result.rows[0], "_ts_valid_from"),
        &Value::Integer(i64::MIN)
    );
}

/// An all-versions read returns each version's own `_ts_system`.
#[tokio::test]
async fn all_versions_read_returns_each_version_stamp() {
    let db = open(
        "CREATE COLLECTION r (id BIGINT PRIMARY KEY, v BIGINT) \
         WITH (engine='columnar', bitemporal=true)",
    )
    .await;
    sql(&db, "INSERT INTO r (id, v) VALUES (1, 10)").await;
    sql(&db, "UPDATE r SET v = 11 WHERE id = 1").await;
    let result = sql(&db, "SELECT v, _ts_system FROM r AS OF SYSTEM TIME NULL").await;
    let versions: Vec<(i64, i64)> = result
        .rows
        .iter()
        .map(|row| {
            (
                cell(&result, row, "v").as_i64().unwrap(),
                cell(&result, row, "_ts_system").as_i64().unwrap(),
            )
        })
        .collect();
    assert_eq!(versions.len(), 2, "{versions:?}");
    assert_eq!(versions[0].0, 10);
    assert_eq!(versions[1].0, 11);
    // Both versions can fall in one millisecond.
    assert!(versions[0].1 <= versions[1].1, "{versions:?}");
}

/// A plain columnar collection holds no audit columns.
#[tokio::test]
async fn a_plain_collection_has_no_audit_columns() {
    let db = open("CREATE COLLECTION r (id BIGINT PRIMARY KEY, v BIGINT) WITH (engine='columnar')")
        .await;
    sql(&db, "INSERT INTO r (id, v) VALUES (1, 10)").await;
    let result = sql(&db, "SELECT * FROM r").await;
    assert!(
        !result.columns.iter().any(|c| AUDIT.contains(&c.as_str())),
        "{:?}",
        result.columns
    );
}

/// A bitemporal timeseries collection holds the triple too.
#[tokio::test]
async fn a_bitemporal_timeseries_collection_holds_the_audit_columns() {
    let db = open(
        "CREATE TIMESERIES COLLECTION m (time TIMESTAMP NOT NULL, v FLOAT64) \
         PARTITION BY TIME(1h) WITH (bitemporal=true)",
    )
    .await;
    sql(
        &db,
        "INSERT INTO m (time, v) VALUES ('2024-06-01 12:00:00', 1.5)",
    )
    .await;
    let result = sql(&db, "SELECT * FROM m").await;
    assert_eq!(&result.columns[..3], &AUDIT);
    let row = &result.rows[0];
    assert_eq!(
        cell(&result, row, "_ts_valid_from"),
        &Value::Integer(i64::MIN)
    );
    assert_eq!(
        cell(&result, row, "_ts_valid_until"),
        &Value::Integer(i64::MAX)
    );
}
