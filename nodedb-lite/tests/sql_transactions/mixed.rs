// SPDX-License-Identifier: Apache-2.0
//! One block writes schemaless, strict and columnar rows in one batch.

use nodedb_lite::{NodeDbLite, StorageEngine};
use nodedb_types::value::Value;

use super::support::{open_disk, run, seed, sql};

/// Create `docs`, strict `people` and columnar `metrics`.
async fn seed_all<S: StorageEngine>(db: &NodeDbLite<S>) {
    seed(db).await;
    sql(
        db,
        "CREATE COLLECTION people (id BIGINT NOT NULL PRIMARY KEY, n BIGINT) WITH storage = 'strict'",
    )
    .await;
    sql(
        db,
        "CREATE COLLECTION metrics (id BIGINT PRIMARY KEY, n BIGINT) WITH (engine='columnar')",
    )
    .await;
}

/// How many rows each collection returns for its key `id`: docs 'c',
/// people 7 and metrics 7.
async fn found<S: StorageEngine>(db: &NodeDbLite<S>) -> [usize; 3] {
    [
        sql(db, "SELECT n FROM docs WHERE id = 'c'")
            .await
            .rows
            .len(),
        sql(db, "SELECT n FROM people WHERE id = 7")
            .await
            .rows
            .len(),
        sql(db, "SELECT n FROM metrics WHERE id = 7")
            .await
            .rows
            .len(),
    ]
}

const WRITES: [&str; 3] = [
    "INSERT INTO docs (id, n) VALUES ('c', 3)",
    "INSERT INTO people (id, n) VALUES (7, 70)",
    "INSERT INTO metrics (id, n) VALUES (7, 700)",
];

#[tokio::test]
async fn one_commit_persists_all_three_engines_across_reopen() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("mixed_commit.pagedb");
    {
        let db = open_disk(&path).await;
        seed_all(&db).await;
        let mut session = db.session();
        run(&mut session, "BEGIN").await;
        for write in WRITES {
            run(&mut session, write).await;
        }
        assert_eq!(
            found(&db).await,
            [0, 0, 0],
            "uncommitted writes stay private"
        );
        run(&mut session, "COMMIT").await;
        assert_eq!(found(&db).await, [1, 1, 1]);
        drop(session);
        db.shutdown().await;
    }
    let db = open_disk(&path).await;
    assert_eq!(found(&db).await, [1, 1, 1]);
    assert_eq!(
        sql(&db, "SELECT n FROM people WHERE id = 7").await.rows,
        vec![vec![Value::Integer(70)]]
    );
    assert_eq!(
        sql(&db, "SELECT n FROM metrics WHERE id = 7").await.rows,
        vec![vec![Value::Integer(700)]]
    );
}

#[tokio::test]
async fn one_rollback_discards_all_three_engines_across_reopen() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("mixed_rollback.pagedb");
    {
        let db = open_disk(&path).await;
        seed_all(&db).await;
        let mut session = db.session();
        run(&mut session, "BEGIN").await;
        for write in WRITES {
            run(&mut session, write).await;
        }
        run(&mut session, "ROLLBACK").await;
        assert_eq!(found(&db).await, [0, 0, 0]);
        drop(session);
        db.shutdown().await;
    }
    let db = open_disk(&path).await;
    assert_eq!(found(&db).await, [0, 0, 0]);
}
