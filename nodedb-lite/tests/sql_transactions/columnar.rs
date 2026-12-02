// SPDX-License-Identifier: Apache-2.0
//! Columnar and timeseries collections inside a transaction block.

use nodedb_lite::{LiteSession, NodeDbLite, StorageEngine, TxnStatus};
use nodedb_types::value::Value;

use super::support::{open_mem, refused, run, sql};

/// Create columnar `metrics` with rows 1 and 2.
async fn seed_metrics<S: StorageEngine>(db: &NodeDbLite<S>) {
    sql(
        db,
        "CREATE COLLECTION metrics (id BIGINT PRIMARY KEY, n BIGINT) WITH (engine='columnar')",
    )
    .await;
    sql(db, "INSERT INTO metrics (id, n) VALUES (1, 10), (2, 20)").await;
}

fn int_column(result: &nodedb_types::result::QueryResult) -> Vec<i64> {
    result
        .rows
        .iter()
        .map(|row| match row.first() {
            Some(Value::Integer(value)) => *value,
            other => panic!("column is {other:?}"),
        })
        .collect()
}

async fn published<S: StorageEngine>(db: &NodeDbLite<S>) -> Vec<i64> {
    int_column(&sql(db, "SELECT id FROM metrics ORDER BY id").await)
}

async fn ids_in<S: StorageEngine>(session: &mut LiteSession<'_, S>, query: &str) -> Vec<i64> {
    int_column(&run(session, query).await)
}

async fn n_of<S: StorageEngine>(session: &mut LiteSession<'_, S>, id: i64) -> Vec<i64> {
    ids_in(session, &format!("SELECT n FROM metrics WHERE id = {id}")).await
}

#[tokio::test]
async fn commit_persists_columnar_writes() {
    let db = open_mem().await;
    seed_metrics(&db).await;
    let mut session = db.session();
    run(&mut session, "BEGIN").await;
    run(&mut session, "INSERT INTO metrics (id, n) VALUES (3, 30)").await;
    run(&mut session, "UPDATE metrics SET n = 21 WHERE id = 2").await;
    run(&mut session, "DELETE FROM metrics WHERE id = 1").await;
    // A second statement on the same collection reuses the block's lease.
    run(&mut session, "INSERT INTO metrics (id, n) VALUES (4, 40)").await;
    assert_eq!(
        published(&db).await,
        [1, 2],
        "uncommitted writes stay private"
    );
    run(&mut session, "COMMIT").await;
    assert_eq!(published(&db).await, [2, 3, 4]);
    assert_eq!(
        int_column(&sql(&db, "SELECT n FROM metrics WHERE id = 2").await),
        [21]
    );
}

#[tokio::test]
async fn rollback_discards_columnar_writes() {
    let db = open_mem().await;
    seed_metrics(&db).await;
    let mut session = db.session();
    run(&mut session, "BEGIN").await;
    run(&mut session, "INSERT INTO metrics (id, n) VALUES (3, 30)").await;
    run(&mut session, "DELETE FROM metrics WHERE id = 1").await;
    run(&mut session, "ROLLBACK").await;
    assert_eq!(published(&db).await, [1, 2]);
    // The rolled-back block released the collection's lease.
    sql(&db, "INSERT INTO metrics (id, n) VALUES (3, 30)").await;
    assert_eq!(published(&db).await, [1, 2, 3]);
}

#[tokio::test]
async fn reads_inside_the_block_see_its_columnar_writes() {
    let db = open_mem().await;
    seed_metrics(&db).await;
    let mut session = db.session();
    run(&mut session, "BEGIN").await;
    run(&mut session, "INSERT INTO metrics (id, n) VALUES (3, 30)").await;
    run(&mut session, "UPDATE metrics SET n = 11 WHERE id = 1").await;
    run(&mut session, "DELETE FROM metrics WHERE id = 2").await;
    assert_eq!(n_of(&mut session, 3).await, [30]);
    assert_eq!(n_of(&mut session, 1).await, [11]);
    assert!(n_of(&mut session, 2).await.is_empty());
    assert_eq!(
        ids_in(&mut session, "SELECT id FROM metrics ORDER BY id").await,
        [1, 3]
    );
    assert_eq!(
        ids_in(
            &mut session,
            "SELECT id FROM metrics WHERE n > 20 ORDER BY id"
        )
        .await,
        [3]
    );
    // A later write's WHERE reads the block's rows.
    run(&mut session, "UPDATE metrics SET n = 31 WHERE n = 30").await;
    assert_eq!(n_of(&mut session, 3).await, [31]);
    assert_eq!(published(&db).await, [1, 2]);
    run(&mut session, "COMMIT").await;
    assert_eq!(published(&db).await, [1, 3]);
    assert_eq!(
        int_column(&sql(&db, "SELECT n FROM metrics WHERE id = 3").await),
        [31]
    );
}

#[tokio::test]
async fn a_duplicate_key_inside_the_block_aborts_it() {
    let db = open_mem().await;
    seed_metrics(&db).await;
    let mut session = db.session();
    run(&mut session, "BEGIN").await;
    run(&mut session, "INSERT INTO metrics (id, n) VALUES (3, 30)").await;
    // The duplicate is a row the block staged, not a published row.
    session
        .execute_sql("INSERT INTO metrics (id, n) VALUES (3, 31)", &[])
        .await
        .expect_err("a duplicate primary key fails");
    assert_eq!(session.status(), TxnStatus::Failed);
    assert_eq!(
        refused(&mut session, "SELECT id FROM metrics").await,
        "25P02"
    );
    run(&mut session, "ROLLBACK").await;
    assert_eq!(published(&db).await, [1, 2]);
}

#[tokio::test]
async fn rollback_to_a_savepoint_restores_the_columnar_candidate() {
    let db = open_mem().await;
    seed_metrics(&db).await;
    let mut session = db.session();
    run(&mut session, "BEGIN").await;
    run(&mut session, "INSERT INTO metrics (id, n) VALUES (3, 30)").await;
    run(&mut session, "SAVEPOINT s1").await;
    run(&mut session, "UPDATE metrics SET n = 33 WHERE id = 3").await;
    run(&mut session, "INSERT INTO metrics (id, n) VALUES (4, 40)").await;
    run(&mut session, "ROLLBACK TO SAVEPOINT s1").await;
    assert_eq!(n_of(&mut session, 3).await, [30]);
    assert!(n_of(&mut session, 4).await.is_empty());
    run(&mut session, "INSERT INTO metrics (id, n) VALUES (5, 50)").await;
    run(&mut session, "COMMIT").await;
    assert_eq!(published(&db).await, [1, 2, 3, 5]);
    assert_eq!(
        int_column(&sql(&db, "SELECT n FROM metrics WHERE id = 3").await),
        [30]
    );
}

#[tokio::test]
async fn timeseries_rows_stage_in_the_block() {
    let db = open_mem().await;
    sql(
        &db,
        "CREATE TIMESERIES COLLECTION cpu (time TIMESTAMP NOT NULL, host TEXT, load FLOAT64) \
         PARTITION BY TIME(1h)",
    )
    .await;
    sql(
        &db,
        "INSERT INTO cpu (time, host, load) VALUES ('2024-06-01 12:00:00', 'web01', 0.5)",
    )
    .await;
    let count = |rows: &nodedb_types::result::QueryResult| rows.rows.len();
    let mut session = db.session();
    run(&mut session, "BEGIN").await;
    run(
        &mut session,
        "INSERT INTO cpu (time, host, load) VALUES ('2024-06-01 12:01:00', 'web02', 0.7)",
    )
    .await;
    assert_eq!(count(&run(&mut session, "SELECT host FROM cpu").await), 2);
    assert_eq!(count(&sql(&db, "SELECT host FROM cpu").await), 1);
    run(&mut session, "ROLLBACK").await;
    assert_eq!(count(&sql(&db, "SELECT host FROM cpu").await), 1);
    run(&mut session, "BEGIN").await;
    run(
        &mut session,
        "INSERT INTO cpu (time, host, load) VALUES ('2024-06-01 12:02:00', 'web03', 0.9)",
    )
    .await;
    run(&mut session, "COMMIT").await;
    assert_eq!(count(&sql(&db, "SELECT host FROM cpu").await), 2);
}
