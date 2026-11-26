// SPDX-License-Identifier: Apache-2.0
//! KV secondary and sorted indexes inside a block. A unique index judges
//! each statement against the block's own rows and the published rows, as
//! Origin does. Index reads of the block see its own writes.

use nodedb_lite::{NodeDbLite, StorageEngine, TxnStatus};
use nodedb_types::value::Value;

use super::support::{open_mem, run, sql};

/// KV `paints` with a unique index on `color`, and row `p1` = red.
async fn seed_paints<S: StorageEngine>(db: &NodeDbLite<S>) {
    sql(
        db,
        "CREATE COLLECTION paints (key TEXT PRIMARY KEY, color TEXT) WITH (engine='kv')",
    )
    .await;
    sql(db, "CREATE UNIQUE INDEX paints_color ON paints (color)").await;
    sql(db, "INSERT INTO paints (key, color) VALUES ('p1', 'red')").await;
}

fn keys(rows: Vec<Vec<Value>>) -> Vec<Value> {
    rows.into_iter().map(|mut row| row.remove(0)).collect()
}

#[tokio::test]
async fn a_unique_clash_with_a_published_row_fails_the_statement() {
    let db = open_mem().await;
    seed_paints(&db).await;
    let mut session = db.session();
    run(&mut session, "BEGIN").await;
    let error = session
        .execute_sql("INSERT INTO paints (key, color) VALUES ('p2', 'red')", &[])
        .await
        .expect_err("the statement clashes with p1");
    assert!(error.to_string().contains("paints_color"), "{error}");
    assert_eq!(session.status(), TxnStatus::Failed);
    run(&mut session, "ROLLBACK").await;
}

#[tokio::test]
async fn a_unique_clash_with_an_own_row_fails_the_statement() {
    let db = open_mem().await;
    seed_paints(&db).await;
    let mut session = db.session();
    run(&mut session, "BEGIN").await;
    run(
        &mut session,
        "INSERT INTO paints (key, color) VALUES ('p2', 'blue')",
    )
    .await;
    session
        .execute_sql("INSERT INTO paints (key, color) VALUES ('p3', 'blue')", &[])
        .await
        .expect_err("the statement clashes with the block's p2");
    run(&mut session, "ROLLBACK").await;
    assert_eq!(
        keys(sql(&db, "SELECT key FROM paints ORDER BY key").await.rows),
        [Value::String("p1".into())]
    );
}

#[tokio::test]
async fn a_moved_value_frees_its_slot_and_lookups_see_own_rows() {
    let db = open_mem().await;
    seed_paints(&db).await;
    let mut session = db.session();
    run(&mut session, "BEGIN").await;
    run(
        &mut session,
        "UPDATE paints SET color = 'green' WHERE key = 'p1'",
    )
    .await;
    // p1 left red in the block, so red is free for p2.
    run(
        &mut session,
        "INSERT INTO paints (key, color) VALUES ('p2', 'red')",
    )
    .await;
    let red = run(&mut session, "SELECT key FROM paints WHERE color = 'red'").await;
    assert_eq!(keys(red.rows), [Value::String("p2".into())]);
    let green = run(&mut session, "SELECT key FROM paints WHERE color = 'green'").await;
    assert_eq!(keys(green.rows), [Value::String("p1".into())]);
    run(&mut session, "COMMIT").await;
    let red = sql(&db, "SELECT key FROM paints WHERE color = 'red'").await;
    assert_eq!(keys(red.rows), [Value::String("p2".into())]);
}

#[tokio::test]
async fn a_sorted_index_ranks_own_rows_and_commits() {
    let db = open_mem().await;
    sql(
        &db,
        "CREATE COLLECTION players (key TEXT PRIMARY KEY, score BIGINT) WITH (engine='kv')",
    )
    .await;
    sql(
        &db,
        "CREATE SORTED INDEX lb ON players (score DESC) KEY key",
    )
    .await;
    sql(&db, "INSERT INTO players (key, score) VALUES ('a', 10)").await;
    let mut session = db.session();
    run(&mut session, "BEGIN").await;
    run(
        &mut session,
        "INSERT INTO players (key, score) VALUES ('b', 30), ('c', 20)",
    )
    .await;
    run(&mut session, "DELETE FROM players WHERE key = 'a'").await;
    let count = run(&mut session, "SELECT SORTED_COUNT(lb)").await.rows;
    assert_eq!(count, vec![vec![Value::Integer(2)]]);
    let outside = sql(&db, "SELECT SORTED_COUNT(lb)").await.rows;
    assert_eq!(outside, vec![vec![Value::Integer(1)]]);
    run(&mut session, "COMMIT").await;
    assert_eq!(
        sql(&db, "SELECT SORTED_COUNT(lb)").await.rows,
        vec![vec![Value::Integer(2)]]
    );
}

#[tokio::test]
async fn a_rolled_back_sorted_write_leaves_the_index() {
    let db = open_mem().await;
    sql(
        &db,
        "CREATE COLLECTION players (key TEXT PRIMARY KEY, score BIGINT) WITH (engine='kv')",
    )
    .await;
    sql(
        &db,
        "CREATE SORTED INDEX lb ON players (score DESC) KEY key",
    )
    .await;
    let mut session = db.session();
    run(&mut session, "BEGIN").await;
    run(
        &mut session,
        "INSERT INTO players (key, score) VALUES ('b', 30)",
    )
    .await;
    run(&mut session, "ROLLBACK").await;
    assert_eq!(
        sql(&db, "SELECT SORTED_COUNT(lb)").await.rows,
        vec![vec![Value::Integer(0)]]
    );
}
