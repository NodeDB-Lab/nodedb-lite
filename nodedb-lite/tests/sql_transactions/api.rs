// SPDX-License-Identifier: Apache-2.0
//! The Rust block API: `NodeDbLite::begin()` and `NodeDbLite::transaction()`.

use std::collections::HashMap;

use nodedb_lite::TxnStatus;
use nodedb_lite::nodedb::TransactionOp;
use nodedb_types::value::Value;

use super::support::{open_mem, published_ids, seed, sql, sqlstate};

#[tokio::test]
async fn commit_publishes_the_block() {
    let db = open_mem().await;
    seed(&db).await;
    let mut tx = db.begin();
    assert_eq!(tx.status(), TxnStatus::InBlock);
    tx.execute_sql("INSERT INTO docs (id, n) VALUES ('c', 3)", &[])
        .await
        .expect("insert");
    tx.execute_sql("DELETE FROM docs WHERE id = 'a'", &[])
        .await
        .expect("delete");
    assert_eq!(published_ids(&db).await, ["a", "b"]);
    tx.commit().await.expect("commit");
    assert_eq!(published_ids(&db).await, ["b", "c"]);
}

#[tokio::test]
async fn drop_of_a_transaction_rolls_it_back() {
    let db = open_mem().await;
    seed(&db).await;
    {
        let mut tx = db.begin();
        tx.execute_sql("INSERT INTO docs (id, n) VALUES ('c', 3)", &[])
            .await
            .expect("insert");
    }
    assert_eq!(published_ids(&db).await, ["a", "b"]);
    // The dropped block released its write admission.
    sql(&db, "INSERT INTO docs (id, n) VALUES ('d', 4)").await;
    assert_eq!(published_ids(&db).await, ["a", "b", "d"]);
}

#[tokio::test]
async fn rollback_discards_the_block() {
    let db = open_mem().await;
    seed(&db).await;
    let mut tx = db.begin();
    tx.execute_sql("UPDATE docs SET n = 10 WHERE id = 'a'", &[])
        .await
        .expect("update");
    tx.rollback().await.expect("rollback");
    assert_eq!(
        sql(&db, "SELECT n FROM docs WHERE id = 'a'").await.rows,
        vec![vec![Value::Integer(1)]]
    );
}

#[tokio::test]
async fn a_transaction_refuses_statements_that_end_its_block() {
    let db = open_mem().await;
    seed(&db).await;
    let mut tx = db.begin();
    for statement in ["COMMIT", "ROLLBACK", "BEGIN"] {
        let error = tx
            .execute_sql(statement, &[])
            .await
            .expect_err(&format!("{statement} is refused"));
        assert_eq!(sqlstate(&error), "25000", "{statement}");
    }
    assert_eq!(tx.status(), TxnStatus::InBlock);
    tx.execute_sql("SAVEPOINT s1", &[])
        .await
        .expect("savepoint");
    tx.rollback().await.expect("rollback");
}

#[tokio::test]
async fn commit_of_an_aborted_transaction_rolls_back_and_fails() {
    let db = open_mem().await;
    seed(&db).await;
    let mut tx = db.begin();
    tx.execute_sql("INSERT INTO docs (id, n) VALUES ('c', 3)", &[])
        .await
        .expect("insert");
    tx.execute_sql("INSERT INTO docs (id, n) VALUES ('a', 9)", &[])
        .await
        .expect_err("duplicate identity");
    assert_eq!(tx.status(), TxnStatus::Failed);
    let error = tx
        .commit()
        .await
        .expect_err("an aborted block does not commit");
    assert_eq!(sqlstate(&error), "25P02");
    assert_eq!(published_ids(&db).await, ["a", "b"]);
}

fn put(id: &str, field: &str, value: i64) -> TransactionOp {
    TransactionOp::Put {
        collection: "docs".into(),
        doc_id: id.into(),
        fields: HashMap::from([(field.to_owned(), Value::Integer(value))]),
    }
}

#[tokio::test]
async fn transaction_applies_every_operation_in_one_commit() {
    let db = open_mem().await;
    seed(&db).await;
    let applied = db
        .transaction(&[
            put("c", "n", 3),
            TransactionOp::Delete {
                collection: "docs".into(),
                doc_id: "a".into(),
            },
            put("b", "n", 20),
        ])
        .await
        .expect("transaction");
    assert_eq!(applied, 3);
    assert_eq!(published_ids(&db).await, ["b", "c"]);
    assert_eq!(
        sql(&db, "SELECT n FROM docs WHERE id = 'b'").await.rows,
        vec![vec![Value::Integer(20)]]
    );
}

#[tokio::test]
async fn transaction_is_atomic_when_an_operation_fails() {
    let db = open_mem().await;
    seed(&db).await;
    // The second put names a reserved field, so it fails after the first staged.
    db.transaction(&[put("c", "n", 3), put("d", "_ts_system", 1)])
        .await
        .expect_err("a reserved field fails the batch");
    assert_eq!(published_ids(&db).await, ["a", "b"]);
    // The failed batch released its write admission.
    db.transaction(&[put("e", "n", 5)])
        .await
        .expect("a later batch");
    assert_eq!(published_ids(&db).await, ["a", "b", "e"]);
}
