// SPDX-License-Identifier: Apache-2.0
//! Statements a block cannot stage fail with 25001 before they run.

use nodedb_lite::TxnStatus;

use super::support::{open_mem, published_ids, refused, run, seed, sql};

#[tokio::test]
async fn ddl_inside_a_block_is_25001() {
    let db = open_mem().await;
    seed(&db).await;
    let mut session = db.session();
    for statement in [
        "CREATE COLLECTION fresh",
        "DROP COLLECTION docs",
        "CREATE INDEX docs_n ON docs (n)",
    ] {
        run(&mut session, "BEGIN").await;
        let error = session
            .execute_sql(statement, &[])
            .await
            .expect_err(&format!("{statement} must be refused"));
        assert_eq!(super::support::sqlstate(&error), "25001", "{statement}");
        assert!(
            error
                .to_string()
                .ends_with("cannot run inside a transaction block"),
            "{error}"
        );
        assert_eq!(session.status(), TxnStatus::Failed, "{statement}");
        run(&mut session, "ROLLBACK").await;
    }
    // Nothing a refused statement named ran.
    assert_eq!(published_ids(&db).await, ["a", "b"]);
    sql(&db, "CREATE COLLECTION fresh").await;
}

#[tokio::test]
async fn an_array_write_inside_a_block_is_25001() {
    let db = open_mem().await;
    seed(&db).await;
    sql(
        &db,
        "CREATE ARRAY grid DIMS (x INT64 [0..63]) ATTRS (v INT64) TILE_EXTENTS (8)",
    )
    .await;
    let mut session = db.session();
    run(&mut session, "BEGIN").await;
    run(&mut session, "INSERT INTO docs (id, n) VALUES ('c', 3)").await;
    assert_eq!(
        refused(&mut session, "INSERT INTO ARRAY grid COORDS (3) VALUES (7)").await,
        "25001"
    );
    assert_eq!(session.status(), TxnStatus::Failed);
    run(&mut session, "ROLLBACK").await;
    assert_eq!(published_ids(&db).await, ["a", "b"]);
}

#[tokio::test]
async fn reads_of_other_engines_run_inside_a_block() {
    let db = open_mem().await;
    seed(&db).await;
    sql(
        &db,
        "CREATE COLLECTION typed (key BIGINT NOT NULL PRIMARY KEY, n INT) WITH storage = 'strict'",
    )
    .await;
    sql(&db, "INSERT INTO typed (key, n) VALUES (1, 2)").await;
    let mut session = db.session();
    run(&mut session, "BEGIN").await;
    run(&mut session, "INSERT INTO docs (id, n) VALUES ('c', 3)").await;
    let typed = run(&mut session, "SELECT n FROM typed").await;
    assert_eq!(typed.rows.len(), 1);
    run(&mut session, "COMMIT").await;
    assert_eq!(published_ids(&db).await, ["a", "b", "c"]);
}

#[tokio::test]
async fn deferrable_is_refused_with_0a000() {
    let db = open_mem().await;
    seed(&db).await;
    let mut session = db.session();
    let error = session
        .execute_sql("START TRANSACTION DEFERRABLE", &[])
        .await
        .expect_err("DEFERRABLE is refused");
    assert_eq!(super::support::sqlstate(&error), "0A000");
    assert_eq!(error.message(), "BEGIN DEFERRABLE is not supported");
    assert_eq!(session.status(), TxnStatus::Idle);
    run(&mut session, "BEGIN NOT DEFERRABLE").await;
    assert_eq!(session.status(), TxnStatus::InBlock);
    run(&mut session, "ROLLBACK").await;
}
