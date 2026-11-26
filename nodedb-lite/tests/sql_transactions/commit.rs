// SPDX-License-Identifier: Apache-2.0
//! COMMIT publishes a block's writes. ROLLBACK discards them.

use nodedb_client::NodeDb;
use nodedb_lite::TxnStatus;
use nodedb_types::error::ErrorCode;
use nodedb_types::value::Value;

use super::support::{open_mem, published_ids, run, seed, sql};

#[tokio::test]
async fn commit_persists_buffered_writes() {
    let db = open_mem().await;
    seed(&db).await;
    let mut session = db.session();
    assert_eq!(
        run(&mut session, "BEGIN").await.command.as_deref(),
        Some("BEGIN")
    );
    assert_eq!(session.status(), TxnStatus::InBlock);
    run(&mut session, "INSERT INTO docs (id, n) VALUES ('c', 3)").await;
    run(&mut session, "UPDATE docs SET n = 20 WHERE id = 'b'").await;
    run(&mut session, "DELETE FROM docs WHERE id = 'a'").await;
    assert_eq!(
        published_ids(&db).await,
        ["a", "b"],
        "uncommitted writes stay private"
    );
    assert_eq!(
        run(&mut session, "COMMIT").await.command.as_deref(),
        Some("COMMIT")
    );
    assert_eq!(session.status(), TxnStatus::Idle);
    assert_eq!(published_ids(&db).await, ["b", "c"]);
    assert_eq!(
        sql(&db, "SELECT n FROM docs WHERE id = 'b'").await.rows,
        vec![vec![Value::Integer(20)]]
    );
}

#[tokio::test]
async fn rollback_discards_buffered_writes() {
    let db = open_mem().await;
    seed(&db).await;
    let mut session = db.session();
    run(&mut session, "START TRANSACTION").await;
    run(&mut session, "INSERT INTO docs (id, n) VALUES ('c', 3)").await;
    run(&mut session, "DELETE FROM docs WHERE id = 'a'").await;
    assert_eq!(
        run(&mut session, "ROLLBACK").await.command.as_deref(),
        Some("ROLLBACK")
    );
    assert_eq!(session.status(), TxnStatus::Idle);
    assert_eq!(published_ids(&db).await, ["a", "b"]);
    assert!(
        sql(&db, "SELECT n FROM docs WHERE id = 'c'")
            .await
            .rows
            .is_empty()
    );
    // The block released its write admission.
    sql(&db, "INSERT INTO docs (id, n) VALUES ('d', 4)").await;
    assert_eq!(published_ids(&db).await, ["a", "b", "d"]);
}

#[tokio::test]
async fn begin_inside_a_block_keeps_the_block() {
    let db = open_mem().await;
    seed(&db).await;
    let mut session = db.session();
    run(&mut session, "BEGIN").await;
    run(&mut session, "INSERT INTO docs (id, n) VALUES ('c', 3)").await;
    run(&mut session, "BEGIN WORK").await;
    assert_eq!(session.status(), TxnStatus::InBlock);
    run(&mut session, "END").await;
    assert_eq!(published_ids(&db).await, ["a", "b", "c"]);
}

#[tokio::test]
async fn every_isolation_level_runs() {
    let db = open_mem().await;
    seed(&db).await;
    let mut session = db.session();
    for begin in [
        "BEGIN ISOLATION LEVEL SERIALIZABLE",
        "BEGIN TRANSACTION ISOLATION LEVEL REPEATABLE READ",
        "START TRANSACTION ISOLATION LEVEL READ COMMITTED, READ WRITE",
        "BEGIN ISOLATION LEVEL READ UNCOMMITTED",
    ] {
        run(&mut session, begin).await;
        assert_eq!(session.status(), TxnStatus::InBlock, "{begin}");
        run(&mut session, "ROLLBACK").await;
    }
}

#[tokio::test]
async fn statements_outside_a_block_commit_on_their_own() {
    let db = open_mem().await;
    seed(&db).await;
    let mut session = db.session();
    run(&mut session, "INSERT INTO docs (id, n) VALUES ('c', 3)").await;
    assert_eq!(session.status(), TxnStatus::Idle);
    assert_eq!(published_ids(&db).await, ["a", "b", "c"]);
    // COMMIT and ROLLBACK with no open block change nothing.
    run(&mut session, "COMMIT").await;
    run(&mut session, "ROLLBACK").await;
    assert_eq!(published_ids(&db).await, ["a", "b", "c"]);
}

#[tokio::test]
async fn plain_execute_sql_refuses_transaction_control() {
    let db = open_mem().await;
    seed(&db).await;
    for statement in [
        "BEGIN",
        "COMMIT",
        "ROLLBACK",
        "SAVEPOINT s1",
        "START TRANSACTION",
    ] {
        let error = db
            .execute_sql(statement, &[])
            .await
            .expect_err(&format!("{statement} needs a session"));
        assert_eq!(
            error.code(),
            ErrorCode::SQL_NOT_ENABLED,
            "{statement}: {error}"
        );
        assert!(error.message().contains("NodeDbLite::begin()"), "{error}");
        assert!(error.message().contains("NodeDbLite::session()"), "{error}");
    }
    // A refused BEGIN opens no block: the next write commits at once.
    sql(&db, "INSERT INTO docs (id, n) VALUES ('c', 3)").await;
    assert_eq!(published_ids(&db).await, ["a", "b", "c"]);
}
