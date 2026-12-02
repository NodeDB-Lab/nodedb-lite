//! SQL parity tests: timeseries collections.
//!
//! DDL syntax differs between Lite and Origin:
//!   Lite   → CREATE TIMESERIES COLLECTION <name> (...) [PARTITION BY TIME(<interval>)]
//!   Origin → CREATE COLLECTION <name> (...) WITH (engine='timeseries')
//!
//! Parity contract for timeseries:
//!   CREATE/DROP — both sides execute without error
//!   INSERT      — acknowledged on both sides
//!   SELECT      — both sides return the inserted rows
//!
//! The timeseries engine in Lite is the columnar engine with a Timeseries
//! profile: SQL INSERT routes through the columnar write path and the
//! declared time column takes the planner's typed instant.

use nodedb_client::NodeDb;

use crate::common::origin::OriginServer;
use crate::common::sql::{OriginPgwire, open_lite};

const CREATE_LITE: &str = "CREATE TIMESERIES COLLECTION ts_parity (
    time  TIMESTAMP NOT NULL,
    host  TEXT,
    cpu   FLOAT64
) PARTITION BY TIME(1h)";

const CREATE_ORIGIN: &str = "CREATE COLLECTION ts_parity (
    time  TIMESTAMP NOT NULL,
    host  TEXT,
    cpu   FLOAT64
) WITH (engine='timeseries')";

#[tokio::test]
async fn timeseries_create_and_drop() {
    let Some(_origin) = OriginServer::try_spawn_with_pgwire() else {
        eprintln!("SKIP: Origin binary unavailable (set NODEDB_BIN or run via `cargo nextest`)");
        return;
    };
    let pg = OriginPgwire::connect().await;
    let db = open_lite().await;

    pg.execute(CREATE_ORIGIN).await;
    db.execute_sql(CREATE_LITE, &[])
        .await
        .expect("Lite CREATE timeseries ts_parity");

    pg.execute("DROP COLLECTION ts_parity").await;
    db.execute_sql("DROP COLLECTION ts_parity", &[])
        .await
        .expect("Lite DROP timeseries ts_parity");
}

#[tokio::test]
async fn timeseries_insert_acknowledged() {
    let Some(_origin) = OriginServer::try_spawn_with_pgwire() else {
        eprintln!("SKIP: Origin binary unavailable (set NODEDB_BIN or run via `cargo nextest`)");
        return;
    };
    let pg = OriginPgwire::connect().await;
    let db = open_lite().await;

    pg.execute(CREATE_ORIGIN).await;
    db.execute_sql(CREATE_LITE, &[]).await.expect("Lite CREATE");

    let sql =
        "INSERT INTO ts_parity (time, host, cpu) VALUES ('2024-06-01 12:00:00', 'web01', 0.45)";

    pg.execute(sql).await;

    let r = db
        .execute_sql(sql, &[])
        .await
        .expect("Lite timeseries INSERT");

    assert!(
        r.rows_affected >= 1,
        "Lite timeseries INSERT must acknowledge >= 1 affected row, got {}",
        r.rows_affected
    );
}

#[tokio::test]
async fn timeseries_select_all_rows() {
    let Some(_origin) = OriginServer::try_spawn_with_pgwire() else {
        eprintln!("SKIP: Origin binary unavailable (set NODEDB_BIN or run via `cargo nextest`)");
        return;
    };
    let pg = OriginPgwire::connect().await;
    let db = open_lite().await;

    pg.execute(CREATE_ORIGIN).await;
    db.execute_sql(CREATE_LITE, &[]).await.expect("Lite CREATE");

    let insert =
        "INSERT INTO ts_parity (time, host, cpu) VALUES ('2024-06-01 12:00:00', 'web01', 0.45)";
    pg.execute(insert).await;
    db.execute_sql(insert, &[]).await.expect("Lite INSERT");

    let origin_rows = pg.query("SELECT time, host, cpu FROM ts_parity").await;
    let lite_result = db
        .execute_sql("SELECT time, host, cpu FROM ts_parity", &[])
        .await
        .expect("Lite SELECT");

    assert_eq!(origin_rows.len(), 1, "Origin must return 1 timeseries row");
    assert_eq!(
        lite_result.rows.len(),
        1,
        "Lite timeseries SELECT must return 1 row after insert, got {}",
        lite_result.rows.len()
    );
}

#[tokio::test]
async fn timeseries_default_columns() {
    // CREATE TIMESERIES without explicit columns uses defaults (time, value).
    // This is a Lite-only DDL path; no matching test against Origin needed
    // since the default columns aren't Origin syntax. The test verifies the
    // DDL succeeds and subsequent INSERT is acknowledged.
    let db = open_lite().await;

    db.execute_sql("CREATE TIMESERIES COLLECTION ts_defaults", &[])
        .await
        .expect("Lite CREATE TIMESERIES defaults");

    let r = db
        .execute_sql(
            "INSERT INTO ts_defaults (time, value) VALUES ('2024-01-01 00:00:00', 1.0)",
            &[],
        )
        .await
        .expect("Lite INSERT into ts_defaults");

    assert!(
        r.rows_affected >= 1,
        "INSERT into default-column timeseries must acknowledge >= 1 row"
    );
}

/// Lite-only: six rows with `cpu` 0..=5, half on `web01` and half on `web02`.
async fn seeded_tail_collection()
-> std::sync::Arc<nodedb_lite::NodeDbLite<nodedb_lite::PagedbStorageMem>> {
    let db = open_lite().await;
    db.execute_sql(
        "CREATE TIMESERIES COLLECTION ts_tail (
            time  TIMESTAMP NOT NULL,
            host  TEXT,
            cpu   FLOAT64
        ) PARTITION BY TIME(1h)",
        &[],
    )
    .await
    .expect("Lite CREATE ts_tail");
    for i in 0..6 {
        let host = if i % 2 == 0 { "web01" } else { "web02" };
        let sql = format!(
            "INSERT INTO ts_tail (time, host, cpu) VALUES ('2024-06-01 12:0{i}:00', '{host}', {i}.0)"
        );
        db.execute_sql(&sql, &[])
            .await
            .expect("Lite INSERT ts_tail");
    }
    db
}

fn column_f64(result: &nodedb_types::result::QueryResult, column: &str) -> Vec<f64> {
    let idx = result
        .columns
        .iter()
        .position(|c| c == column)
        .unwrap_or_else(|| panic!("column {column} missing from {:?}", result.columns));
    result
        .rows
        .iter()
        .map(|row| {
            row[idx]
                .as_f64()
                .unwrap_or_else(|| panic!("column {column} is not numeric: {:?}", row[idx]))
        })
        .collect()
}

#[tokio::test]
async fn timeseries_order_by_limit_offset_skips_before_cutting() {
    let db = seeded_tail_collection().await;
    let r = db
        .execute_sql("SELECT cpu FROM ts_tail ORDER BY cpu LIMIT 3 OFFSET 2", &[])
        .await
        .expect("Lite ORDER BY LIMIT OFFSET");
    assert_eq!(column_f64(&r, "cpu"), vec![2.0, 3.0, 4.0]);
}

#[tokio::test]
async fn timeseries_offset_without_order_returns_the_remaining_rows() {
    let db = seeded_tail_collection().await;
    let r = db
        .execute_sql("SELECT cpu FROM ts_tail LIMIT 10 OFFSET 4", &[])
        .await
        .expect("Lite LIMIT OFFSET");
    assert_eq!(
        r.rows.len(),
        2,
        "6 rows minus OFFSET 4 leaves 2, got {:?}",
        r.rows
    );
}

#[tokio::test]
async fn timeseries_distinct_removes_duplicate_rows() {
    let db = seeded_tail_collection().await;
    let r = db
        .execute_sql("SELECT DISTINCT host FROM ts_tail ORDER BY host", &[])
        .await
        .expect("Lite SELECT DISTINCT");
    let hosts: Vec<_> = r.rows.iter().map(|row| row[0].clone()).collect();
    assert_eq!(
        hosts,
        vec![
            nodedb_types::Value::String("web01".into()),
            nodedb_types::Value::String("web02".into()),
        ]
    );
}

#[tokio::test]
async fn timeseries_window_function_numbers_rows() {
    let db = seeded_tail_collection().await;
    let r = db
        .execute_sql(
            "SELECT cpu, ROW_NUMBER() OVER (ORDER BY cpu) AS rn FROM ts_tail ORDER BY cpu LIMIT 3 OFFSET 1",
            &[],
        )
        .await
        .expect("Lite window function");
    assert_eq!(column_f64(&r, "cpu"), vec![1.0, 2.0, 3.0]);
    assert_eq!(column_f64(&r, "rn"), vec![2.0, 3.0, 4.0]);
}
