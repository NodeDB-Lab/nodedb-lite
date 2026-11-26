// SPDX-License-Identifier: Apache-2.0
//! A committed block survives reopen. A rolled-back block leaves nothing.

use nodedb_types::value::Value;

use super::support::{open_disk, published_ids, run, seed, sql};

#[tokio::test]
async fn reopen_after_commit_keeps_the_block() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("committed.pagedb");
    {
        let db = open_disk(&path).await;
        seed(&db).await;
        let mut session = db.session();
        run(&mut session, "BEGIN").await;
        run(&mut session, "INSERT INTO docs (id, n) VALUES ('c', 3)").await;
        run(&mut session, "UPDATE docs SET n = 20 WHERE id = 'b'").await;
        run(&mut session, "DELETE FROM docs WHERE id = 'a'").await;
        run(&mut session, "COMMIT").await;
        drop(session);
        db.shutdown().await;
    }
    let db = open_disk(&path).await;
    assert_eq!(published_ids(&db).await, ["b", "c"]);
    assert_eq!(
        sql(&db, "SELECT n FROM docs WHERE id = 'b'").await.rows,
        vec![vec![Value::Integer(20)]]
    );
}

#[tokio::test]
async fn reopen_after_rollback_has_none_of_the_block() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("rolled_back.pagedb");
    {
        let db = open_disk(&path).await;
        seed(&db).await;
        let mut session = db.session();
        run(&mut session, "BEGIN").await;
        run(&mut session, "INSERT INTO docs (id, n) VALUES ('c', 3)").await;
        run(&mut session, "DELETE FROM docs WHERE id = 'a'").await;
        run(&mut session, "ROLLBACK").await;
        // A block dropped while open rolls back too.
        let mut tx = db.begin();
        tx.execute_sql("INSERT INTO docs (id, n) VALUES ('d', 4)", &[])
            .await
            .expect("insert");
        drop(tx);
        drop(session);
        db.shutdown().await;
    }
    let db = open_disk(&path).await;
    assert_eq!(published_ids(&db).await, ["a", "b"]);
}
