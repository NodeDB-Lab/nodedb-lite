// SPDX-License-Identifier: Apache-2.0
//! Strict collections inside a transaction block.

use nodedb_lite::{LiteSession, NodeDbLite, StorageEngine, TxnStatus};
use nodedb_types::value::Value;

use super::support::{open_mem, refused, run, sql};

const CREATE: &str = "CREATE COLLECTION people (
    id    BIGINT NOT NULL PRIMARY KEY,
    email TEXT,
    n     BIGINT
) WITH storage = 'strict'";

/// Create `people` with a unique index on `email` and rows 1 and 2.
async fn seed_people<S: StorageEngine>(db: &NodeDbLite<S>) {
    sql(db, CREATE).await;
    sql(db, "CREATE UNIQUE INDEX people_email ON people (email)").await;
    sql(
        db,
        "INSERT INTO people (id, email, n) VALUES (1, 'a@x', 10), (2, 'b@x', 20)",
    )
    .await;
}

/// The `id` column of `query`'s rows, in row order.
fn int_ids(result: &nodedb_types::result::QueryResult) -> Vec<i64> {
    result
        .rows
        .iter()
        .map(|row| match row.first() {
            Some(Value::Integer(id)) => *id,
            other => panic!("id column is {other:?}"),
        })
        .collect()
}

async fn published<S: StorageEngine>(db: &NodeDbLite<S>) -> Vec<i64> {
    int_ids(&sql(db, "SELECT id FROM people ORDER BY id").await)
}

async fn ids_in<S: StorageEngine>(session: &mut LiteSession<'_, S>, query: &str) -> Vec<i64> {
    int_ids(&run(session, query).await)
}

async fn n_of<S: StorageEngine>(session: &mut LiteSession<'_, S>, id: i64) -> Option<Value> {
    run(session, &format!("SELECT n FROM people WHERE id = {id}"))
        .await
        .rows
        .into_iter()
        .next()
        .map(|mut row| row.remove(0))
}

#[tokio::test]
async fn commit_persists_strict_writes() {
    let db = open_mem().await;
    seed_people(&db).await;
    let mut session = db.session();
    run(&mut session, "BEGIN").await;
    run(
        &mut session,
        "INSERT INTO people (id, email, n) VALUES (3, 'c@x', 30)",
    )
    .await;
    run(&mut session, "UPDATE people SET n = 21 WHERE id = 2").await;
    run(&mut session, "DELETE FROM people WHERE id = 1").await;
    assert_eq!(
        published(&db).await,
        [1, 2],
        "uncommitted writes stay private"
    );
    run(&mut session, "COMMIT").await;
    assert_eq!(published(&db).await, [2, 3]);
    assert_eq!(
        sql(&db, "SELECT n FROM people WHERE id = 2").await.rows,
        vec![vec![Value::Integer(21)]]
    );
}

#[tokio::test]
async fn rollback_discards_strict_writes() {
    let db = open_mem().await;
    seed_people(&db).await;
    let mut session = db.session();
    run(&mut session, "BEGIN").await;
    run(
        &mut session,
        "INSERT INTO people (id, email, n) VALUES (3, 'c@x', 30)",
    )
    .await;
    run(&mut session, "DELETE FROM people WHERE id = 1").await;
    run(&mut session, "ROLLBACK").await;
    assert_eq!(published(&db).await, [1, 2]);
    // The rolled-back block released its row locks and admission.
    sql(
        &db,
        "INSERT INTO people (id, email, n) VALUES (3, 'c@x', 30)",
    )
    .await;
    assert_eq!(published(&db).await, [1, 2, 3]);
}

#[tokio::test]
async fn reads_inside_the_block_see_its_strict_writes() {
    let db = open_mem().await;
    seed_people(&db).await;
    let mut session = db.session();
    run(&mut session, "BEGIN").await;
    run(
        &mut session,
        "INSERT INTO people (id, email, n) VALUES (3, 'c@x', 30)",
    )
    .await;
    run(&mut session, "UPDATE people SET n = 11 WHERE id = 1").await;
    run(&mut session, "DELETE FROM people WHERE id = 2").await;
    // Point reads.
    assert_eq!(n_of(&mut session, 3).await, Some(Value::Integer(30)));
    assert_eq!(n_of(&mut session, 1).await, Some(Value::Integer(11)));
    assert_eq!(n_of(&mut session, 2).await, None);
    // Scans.
    assert_eq!(
        ids_in(&mut session, "SELECT id FROM people ORDER BY id").await,
        [1, 3]
    );
    assert_eq!(
        ids_in(
            &mut session,
            "SELECT id FROM people WHERE n > 20 ORDER BY id"
        )
        .await,
        [3]
    );
    // Secondary-index reads.
    assert_eq!(
        ids_in(&mut session, "SELECT id FROM people WHERE email = 'c@x'").await,
        [3]
    );
    assert!(
        ids_in(&mut session, "SELECT id FROM people WHERE email = 'b@x'")
            .await
            .is_empty()
    );
    // A later write's WHERE reads the block's rows.
    run(&mut session, "UPDATE people SET n = 31 WHERE email = 'c@x'").await;
    assert_eq!(n_of(&mut session, 3).await, Some(Value::Integer(31)));
    // Other readers see published rows only.
    assert_eq!(published(&db).await, [1, 2]);
    run(&mut session, "COMMIT").await;
    assert_eq!(published(&db).await, [1, 3]);
    assert_eq!(
        sql(&db, "SELECT id FROM people WHERE email = 'c@x'")
            .await
            .rows,
        vec![vec![Value::Integer(3)]]
    );
}

#[tokio::test]
async fn a_unique_violation_inside_the_block_aborts_it() {
    let db = open_mem().await;
    seed_people(&db).await;
    let mut session = db.session();
    run(&mut session, "BEGIN").await;
    run(
        &mut session,
        "INSERT INTO people (id, email, n) VALUES (3, 'c@x', 30)",
    )
    .await;
    // The duplicate is a row the block staged, not a published row.
    let error = session
        .execute_sql(
            "INSERT INTO people (id, email, n) VALUES (4, 'c@x', 40)",
            &[],
        )
        .await
        .expect_err("a duplicate unique value fails");
    assert!(error.is_constraint_violation(), "{error:?}");
    assert_eq!(session.status(), TxnStatus::Failed);
    assert_eq!(
        refused(&mut session, "SELECT id FROM people").await,
        "25P02"
    );
    run(&mut session, "ROLLBACK").await;
    assert_eq!(published(&db).await, [1, 2]);

    // A duplicate primary key against a published row fails at once too.
    run(&mut session, "BEGIN").await;
    session
        .execute_sql(
            "INSERT INTO people (id, email, n) VALUES (1, 'z@x', 1)",
            &[],
        )
        .await
        .expect_err("a duplicate primary key fails");
    assert_eq!(session.status(), TxnStatus::Failed);
    run(&mut session, "ROLLBACK").await;
}

#[tokio::test]
async fn a_moved_unique_value_frees_it_inside_the_block() {
    let db = open_mem().await;
    seed_people(&db).await;
    let mut session = db.session();
    run(&mut session, "BEGIN").await;
    run(&mut session, "UPDATE people SET email = 'q@x' WHERE id = 1").await;
    run(
        &mut session,
        "INSERT INTO people (id, email, n) VALUES (3, 'a@x', 30)",
    )
    .await;
    run(&mut session, "COMMIT").await;
    assert_eq!(
        sql(&db, "SELECT id FROM people WHERE email = 'a@x'")
            .await
            .rows,
        vec![vec![Value::Integer(3)]]
    );
}

#[tokio::test]
async fn rollback_to_a_savepoint_restores_the_strict_candidate() {
    let db = open_mem().await;
    seed_people(&db).await;
    let mut session = db.session();
    run(&mut session, "BEGIN").await;
    run(
        &mut session,
        "INSERT INTO people (id, email, n) VALUES (3, 'c@x', 30)",
    )
    .await;
    run(&mut session, "SAVEPOINT s1").await;
    run(&mut session, "UPDATE people SET n = 33 WHERE id = 3").await;
    run(
        &mut session,
        "INSERT INTO people (id, email, n) VALUES (4, 'd@x', 40)",
    )
    .await;
    session
        .execute_sql(
            "INSERT INTO people (id, email, n) VALUES (5, 'd@x', 50)",
            &[],
        )
        .await
        .expect_err("a duplicate unique value fails");
    assert_eq!(session.status(), TxnStatus::Failed);
    run(&mut session, "ROLLBACK TO SAVEPOINT s1").await;
    assert_eq!(session.status(), TxnStatus::InBlock);
    assert_eq!(n_of(&mut session, 3).await, Some(Value::Integer(30)));
    assert_eq!(n_of(&mut session, 4).await, None);
    // The restored candidate accepts the value the dropped row held.
    run(
        &mut session,
        "INSERT INTO people (id, email, n) VALUES (5, 'd@x', 50)",
    )
    .await;
    run(&mut session, "COMMIT").await;
    assert_eq!(published(&db).await, [1, 2, 3, 5]);
}

#[tokio::test]
async fn transaction_api_stages_strict_operations() {
    use nodedb_lite::nodedb::TransactionOp;
    use std::collections::HashMap;

    let db = open_mem().await;
    sql(
        &db,
        "CREATE COLLECTION tags (name TEXT NOT NULL PRIMARY KEY, n BIGINT) WITH storage = 'strict'",
    )
    .await;
    sql(&db, "INSERT INTO tags (name, n) VALUES ('old', 1)").await;
    let ops = [
        TransactionOp::Put {
            collection: "tags".into(),
            doc_id: "new".into(),
            fields: HashMap::from([("n".to_owned(), Value::Integer(2))]),
        },
        TransactionOp::Delete {
            collection: "tags".into(),
            doc_id: "old".into(),
        },
    ];
    assert_eq!(db.transaction(&ops).await.expect("transaction"), 2);
    assert_eq!(
        sql(&db, "SELECT name, n FROM tags").await.rows,
        vec![vec![Value::String("new".into()), Value::Integer(2)]]
    );
}
