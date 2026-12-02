// SPDX-License-Identifier: Apache-2.0
//! `INSERT ... SELECT`, `UPDATE ... FROM` and `MERGE` inside a block.
//!
//! The shared planner admits these only into a document collection, as on
//! Origin. Into a columnar or KV target they fail with the same planner
//! error inside a block and outside one. Into a schemaless or strict target
//! they read the block's own source and target rows, commit, and roll back.

use nodedb_client::NodeDb;
use nodedb_lite::{NodeDbLite, StorageEngine};
use nodedb_types::value::Value;

use super::support::{ids, open_mem, run, sql};

/// The schemaless and strict document targets.
const TARGETS: [&str; 2] = ["dst", "sdst"];

/// Document source `src` with rows `a` (n = 1) and `b` (n = 2), and the
/// empty targets in [`TARGETS`].
async fn seed_documents<S: StorageEngine>(db: &NodeDbLite<S>) {
    sql(db, "CREATE COLLECTION src").await;
    sql(db, "INSERT INTO src (id, n) VALUES ('a', 1), ('b', 2)").await;
    sql(db, "CREATE COLLECTION dst").await;
    sql(
        db,
        "CREATE COLLECTION sdst (id TEXT NOT NULL PRIMARY KEY, n BIGINT) WITH storage = 'strict'",
    )
    .await;
}

/// The published `n` of row `id` of `collection`.
async fn n_of<S: StorageEngine>(db: &NodeDbLite<S>, collection: &str, id: &str) -> Vec<Vec<Value>> {
    sql(db, &format!("SELECT n FROM {collection} WHERE id = '{id}'"))
        .await
        .rows
}

fn ints(values: &[i64]) -> Vec<Vec<Value>> {
    values.iter().map(|n| vec![Value::Integer(*n)]).collect()
}

#[tokio::test]
async fn set_writes_into_columnar_and_kv_fail_as_outside_a_block() {
    let db = open_mem().await;
    sql(&db, "CREATE COLLECTION src").await;
    sql(&db, "INSERT INTO src (id, n) VALUES ('a', 1)").await;
    sql(
        &db,
        "CREATE COLLECTION cols (id TEXT PRIMARY KEY, n BIGINT) WITH (engine='columnar')",
    )
    .await;
    sql(
        &db,
        "CREATE COLLECTION cache (id TEXT PRIMARY KEY, n BIGINT) WITH (engine='kv')",
    )
    .await;
    for target in ["cols", "cache"] {
        let statements = [
            format!("INSERT INTO {target} (id, n) SELECT id, n FROM src"),
            format!("UPDATE {target} SET n = s.n FROM src AS s WHERE {target}.id = s.id"),
            format!(
                "MERGE INTO {target} AS t USING (SELECT id, n FROM src) AS s ON t.id = s.id \
                 WHEN MATCHED THEN UPDATE SET n = s.n"
            ),
        ];
        for statement in statements {
            let outside = db
                .execute_sql(&statement, &[])
                .await
                .expect_err(&format!("{statement} must fail outside a block"));
            assert!(
                outside.to_string().contains("not supported"),
                "{statement}: {outside}"
            );
            let mut session = db.session();
            run(&mut session, "BEGIN").await;
            let inside = session
                .execute_sql(&statement, &[])
                .await
                .expect_err(&format!("{statement} must fail inside a block"));
            assert_eq!(inside.to_string(), outside.to_string(), "{statement}");
            run(&mut session, "ROLLBACK").await;
        }
        let scan = format!("SELECT * FROM {target}");
        assert!(sql(&db, &scan).await.rows.is_empty(), "{target}");
    }
}

#[tokio::test]
async fn insert_select_into_documents_reads_own_source_rows_and_commits() {
    let db = open_mem().await;
    seed_documents(&db).await;
    let mut session = db.session();
    run(&mut session, "BEGIN").await;
    // The source row 'c' exists only in the block.
    run(&mut session, "INSERT INTO src (id, n) VALUES ('c', 3)").await;
    for target in TARGETS {
        run(
            &mut session,
            &format!("INSERT INTO {target} (id, n) SELECT id, n FROM src"),
        )
        .await;
        let scan = format!("SELECT id FROM {target} ORDER BY id");
        assert_eq!(
            ids(&run(&mut session, &scan).await),
            ["a", "b", "c"],
            "{target}"
        );
        assert!(
            ids(&sql(&db, &scan).await).is_empty(),
            "{target} unpublished"
        );
    }
    run(&mut session, "COMMIT").await;
    for target in TARGETS {
        let scan = format!("SELECT id FROM {target} ORDER BY id");
        assert_eq!(ids(&sql(&db, &scan).await), ["a", "b", "c"], "{target}");
        assert_eq!(n_of(&db, target, "c").await, ints(&[3]), "{target}");
    }
}

#[tokio::test]
async fn insert_select_into_documents_rolls_back() {
    let db = open_mem().await;
    seed_documents(&db).await;
    let mut session = db.session();
    run(&mut session, "BEGIN").await;
    run(&mut session, "INSERT INTO src (id, n) VALUES ('c', 3)").await;
    for target in TARGETS {
        run(
            &mut session,
            &format!("INSERT INTO {target} (id, n) SELECT id, n FROM src"),
        )
        .await;
    }
    run(&mut session, "ROLLBACK").await;
    for target in TARGETS {
        let scan = format!("SELECT id FROM {target}");
        assert!(ids(&sql(&db, &scan).await).is_empty(), "{target}");
    }
    assert_eq!(
        ids(&sql(&db, "SELECT id FROM src ORDER BY id").await),
        ["a", "b"]
    );
}

#[tokio::test]
async fn update_from_and_merge_into_documents_read_own_rows_and_commit() {
    let db = open_mem().await;
    seed_documents(&db).await;
    for target in TARGETS {
        sql(
            &db,
            &format!("INSERT INTO {target} (id, n) VALUES ('a', 10)"),
        )
        .await;
    }
    let mut session = db.session();
    run(&mut session, "BEGIN").await;
    // The source row 'c' exists only in the block.
    run(&mut session, "INSERT INTO src (id, n) VALUES ('c', 3)").await;
    for target in TARGETS {
        // The target row 'b' exists only in the block.
        run(
            &mut session,
            &format!("INSERT INTO {target} (id, n) VALUES ('b', 20)"),
        )
        .await;
        run(
            &mut session,
            &format!("UPDATE {target} SET n = s.n FROM src AS s WHERE {target}.id = s.id"),
        )
        .await;
        run(
            &mut session,
            &format!(
                "MERGE INTO {target} AS t USING (SELECT id, n FROM src) AS s ON t.id = s.id \
                 WHEN MATCHED THEN UPDATE SET n = t.n + 100 \
                 WHEN NOT MATCHED THEN INSERT (id, n) VALUES (s.id, s.n)"
            ),
        )
        .await;
        let rows = run(&mut session, &format!("SELECT n FROM {target} ORDER BY id")).await;
        assert_eq!(rows.rows, ints(&[101, 102, 3]), "{target}");
        assert_eq!(
            n_of(&db, target, "a").await,
            ints(&[10]),
            "{target} unpublished"
        );
    }
    run(&mut session, "COMMIT").await;
    for target in TARGETS {
        assert_eq!(n_of(&db, target, "a").await, ints(&[101]), "{target}");
        assert_eq!(n_of(&db, target, "b").await, ints(&[102]), "{target}");
        assert_eq!(n_of(&db, target, "c").await, ints(&[3]), "{target}");
    }
}

#[tokio::test]
async fn update_from_and_merge_into_documents_roll_back() {
    let db = open_mem().await;
    seed_documents(&db).await;
    for target in TARGETS {
        sql(
            &db,
            &format!("INSERT INTO {target} (id, n) VALUES ('a', 10)"),
        )
        .await;
    }
    let mut session = db.session();
    run(&mut session, "BEGIN").await;
    for target in TARGETS {
        run(
            &mut session,
            &format!("UPDATE {target} SET n = s.n FROM src AS s WHERE {target}.id = s.id"),
        )
        .await;
        run(
            &mut session,
            &format!(
                "MERGE INTO {target} AS t USING (SELECT id, n FROM src) AS s ON t.id = s.id \
                 WHEN NOT MATCHED THEN INSERT (id, n) VALUES (s.id, s.n)"
            ),
        )
        .await;
    }
    run(&mut session, "ROLLBACK").await;
    for target in TARGETS {
        assert_eq!(n_of(&db, target, "a").await, ints(&[10]), "{target}");
        assert!(n_of(&db, target, "b").await.is_empty(), "{target}");
    }
}
