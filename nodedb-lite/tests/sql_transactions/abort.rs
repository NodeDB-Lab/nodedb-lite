// SPDX-License-Identifier: Apache-2.0
//! An error aborts the block. Every later statement fails with 25P02 until
//! ROLLBACK.

use nodedb_lite::TxnStatus;

use super::support::{open_mem, published_ids, refused, run, seed};

#[tokio::test]
async fn a_failed_statement_aborts_the_block_until_rollback() {
    let db = open_mem().await;
    seed(&db).await;
    let mut session = db.session();
    run(&mut session, "BEGIN").await;
    run(&mut session, "INSERT INTO docs (id, n) VALUES ('c', 3)").await;
    session
        .execute_sql("INSERT INTO docs (id, n) VALUES ('a', 9)", &[])
        .await
        .expect_err("a duplicate identity fails");
    assert_eq!(session.status(), TxnStatus::Failed);
    for statement in [
        "SELECT id FROM docs",
        "INSERT INTO docs (id, n) VALUES ('d', 4)",
        "SAVEPOINT s1",
        "RELEASE SAVEPOINT s1",
        "BEGIN",
    ] {
        assert_eq!(
            refused(&mut session, statement).await,
            "25P02",
            "{statement}"
        );
    }
    let error = session
        .execute_sql("SELECT id FROM docs", &[])
        .await
        .expect_err("aborted");
    assert_eq!(
        error.message(),
        "current transaction is aborted, commands ignored until end of transaction block"
    );
    run(&mut session, "ROLLBACK").await;
    assert_eq!(session.status(), TxnStatus::Idle);
    assert_eq!(published_ids(&db).await, ["a", "b"]);
    run(&mut session, "SELECT id FROM docs").await;
}

#[tokio::test]
async fn commit_of_an_aborted_block_rolls_it_back() {
    let db = open_mem().await;
    seed(&db).await;
    let mut session = db.session();
    run(&mut session, "BEGIN").await;
    run(&mut session, "INSERT INTO docs (id, n) VALUES ('c', 3)").await;
    session
        .execute_sql("INSERT INTO docs (id, n) VALUES ('c', 4)", &[])
        .await
        .expect_err("a duplicate of an own insert fails");
    let ended = run(&mut session, "COMMIT").await;
    assert_eq!(ended.command.as_deref(), Some("ROLLBACK"));
    assert_eq!(session.status(), TxnStatus::Idle);
    assert_eq!(published_ids(&db).await, ["a", "b"]);
}

#[tokio::test]
async fn a_planning_error_aborts_the_block() {
    let db = open_mem().await;
    seed(&db).await;
    let mut session = db.session();
    run(&mut session, "BEGIN").await;
    session
        .execute_sql("SELEC id FROM docs", &[])
        .await
        .expect_err("a syntax error fails");
    assert_eq!(session.status(), TxnStatus::Failed);
    assert_eq!(refused(&mut session, "SELECT id FROM docs").await, "25P02");
    run(&mut session, "ABORT").await;
    assert_eq!(session.status(), TxnStatus::Idle);
}
