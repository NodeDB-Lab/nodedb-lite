// SPDX-License-Identifier: Apache-2.0
//! SAVEPOINT, RELEASE SAVEPOINT and ROLLBACK TO SAVEPOINT.

use nodedb_lite::TxnStatus;
use nodedb_types::value::Value;

use super::support::{ids, n_in, open_mem, published_ids, refused, run, seed};

#[tokio::test]
async fn rollback_to_a_savepoint_recovers_an_aborted_block() {
    let db = open_mem().await;
    seed(&db).await;
    let mut session = db.session();
    run(&mut session, "BEGIN").await;
    run(&mut session, "INSERT INTO docs (id, n) VALUES ('c', 3)").await;
    run(&mut session, "SAVEPOINT s1").await;
    run(&mut session, "INSERT INTO docs (id, n) VALUES ('d', 4)").await;
    run(&mut session, "UPDATE docs SET n = 30 WHERE id = 'c'").await;
    session
        .execute_sql("INSERT INTO docs (id, n) VALUES ('d', 5)", &[])
        .await
        .expect_err("a duplicate identity fails");
    assert_eq!(session.status(), TxnStatus::Failed);
    let restored = run(&mut session, "ROLLBACK TO SAVEPOINT s1").await;
    assert_eq!(restored.command.as_deref(), Some("ROLLBACK"));
    assert_eq!(session.status(), TxnStatus::InBlock);
    assert_eq!(n_in(&mut session, "c").await, Some(Value::Integer(3)));
    assert_eq!(n_in(&mut session, "d").await, None);
    assert_eq!(
        ids(&run(&mut session, "SELECT id FROM docs ORDER BY id").await),
        ["a", "b", "c"]
    );
    // The savepoint stays after a rollback to it.
    run(&mut session, "INSERT INTO docs (id, n) VALUES ('e', 6)").await;
    run(&mut session, "rollback to s1").await;
    assert_eq!(n_in(&mut session, "e").await, None);
    run(&mut session, "COMMIT").await;
    assert_eq!(published_ids(&db).await, ["a", "b", "c"]);
}

#[tokio::test]
async fn a_savepoint_before_the_first_write_restores_an_empty_block() {
    let db = open_mem().await;
    seed(&db).await;
    let mut session = db.session();
    run(&mut session, "BEGIN").await;
    run(&mut session, "SAVEPOINT start").await;
    run(&mut session, "INSERT INTO docs (id, n) VALUES ('c', 3)").await;
    run(&mut session, "ROLLBACK TO start").await;
    assert_eq!(n_in(&mut session, "c").await, None);
    run(&mut session, "INSERT INTO docs (id, n) VALUES ('d', 4)").await;
    run(&mut session, "COMMIT").await;
    assert_eq!(published_ids(&db).await, ["a", "b", "d"]);
}

#[tokio::test]
async fn release_keeps_writes_and_forgets_the_savepoint() {
    let db = open_mem().await;
    seed(&db).await;
    let mut session = db.session();
    run(&mut session, "BEGIN").await;
    run(&mut session, "SAVEPOINT s1").await;
    run(&mut session, "INSERT INTO docs (id, n) VALUES ('c', 3)").await;
    assert_eq!(
        run(&mut session, "RELEASE SAVEPOINT s1")
            .await
            .command
            .as_deref(),
        Some("RELEASE")
    );
    assert_eq!(
        refused(&mut session, "ROLLBACK TO SAVEPOINT s1").await,
        "3B001"
    );
    assert_eq!(session.status(), TxnStatus::Failed);
    run(&mut session, "ROLLBACK").await;
}

#[tokio::test]
async fn an_unknown_savepoint_is_3b001() {
    let db = open_mem().await;
    seed(&db).await;
    let mut session = db.session();
    run(&mut session, "BEGIN").await;
    let error = session
        .execute_sql("RELEASE SAVEPOINT nope", &[])
        .await
        .expect_err("unknown savepoint");
    assert_eq!(super::support::sqlstate(&error), "3B001");
    assert_eq!(error.message(), "savepoint \"nope\" does not exist");
    run(&mut session, "ROLLBACK").await;
    run(&mut session, "BEGIN").await;
    assert_eq!(
        refused(&mut session, "ROLLBACK TO SAVEPOINT nope").await,
        "3B001"
    );
    run(&mut session, "ROLLBACK").await;
}

#[tokio::test]
async fn savepoint_commands_outside_a_block_are_25p01() {
    let db = open_mem().await;
    seed(&db).await;
    let mut session = db.session();
    for statement in [
        "SAVEPOINT s1",
        "ROLLBACK TO SAVEPOINT s1",
        "RELEASE SAVEPOINT s1",
    ] {
        assert_eq!(
            refused(&mut session, statement).await,
            "25P01",
            "{statement}"
        );
        assert_eq!(session.status(), TxnStatus::Idle);
    }
    let error = session
        .execute_sql("SAVEPOINT s1", &[])
        .await
        .expect_err("outside a block");
    assert_eq!(
        error.message(),
        "SAVEPOINT can only be used in transaction blocks"
    );
}
