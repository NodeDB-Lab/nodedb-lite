// SPDX-License-Identifier: Apache-2.0
//! Reads inside a block see its own writes. Reads outside it do not.

use nodedb_types::value::Value;

use super::support::{ids, n_in, open_mem, published_ids, run, seed, sql};

#[tokio::test]
async fn point_reads_see_own_insert_update_and_delete() {
    let db = open_mem().await;
    seed(&db).await;
    let mut session = db.session();
    run(&mut session, "BEGIN").await;
    run(&mut session, "INSERT INTO docs (id, n) VALUES ('c', 3)").await;
    run(&mut session, "UPDATE docs SET n = 20 WHERE id = 'b'").await;
    run(&mut session, "DELETE FROM docs WHERE id = 'a'").await;
    assert_eq!(n_in(&mut session, "c").await, Some(Value::Integer(3)));
    assert_eq!(n_in(&mut session, "b").await, Some(Value::Integer(20)));
    assert_eq!(n_in(&mut session, "a").await, None);
    run(&mut session, "ROLLBACK").await;
}

#[tokio::test]
async fn scans_merge_own_writes_over_published_rows() {
    let db = open_mem().await;
    seed(&db).await;
    let mut session = db.session();
    run(&mut session, "BEGIN").await;
    run(&mut session, "INSERT INTO docs (id, n) VALUES ('c', 3)").await;
    run(&mut session, "UPDATE docs SET n = 20 WHERE id = 'b'").await;
    run(&mut session, "DELETE FROM docs WHERE id = 'a'").await;
    let all = run(&mut session, "SELECT id, n FROM docs ORDER BY id").await;
    assert_eq!(ids(&all), ["b", "c"]);
    let filtered = run(&mut session, "SELECT id FROM docs WHERE n > 2 ORDER BY id").await;
    assert_eq!(
        ids(&filtered),
        ["b", "c"],
        "the filter reads own updates and inserts"
    );
    let counted = run(&mut session, "SELECT COUNT(*) AS total FROM docs").await;
    assert_eq!(counted.rows, vec![vec![Value::Integer(2)]]);
    run(&mut session, "ROLLBACK").await;
}

#[tokio::test]
async fn predicate_writes_target_own_writes() {
    let db = open_mem().await;
    seed(&db).await;
    let mut session = db.session();
    run(&mut session, "BEGIN").await;
    run(&mut session, "INSERT INTO docs (id, n) VALUES ('c', 5)").await;
    let updated = run(&mut session, "UPDATE docs SET n = 50 WHERE n = 5").await;
    assert_eq!(
        updated.rows_affected, 1,
        "UPDATE ... WHERE finds the block's own insert"
    );
    let deleted = run(&mut session, "DELETE FROM docs WHERE n = 50").await;
    assert_eq!(
        deleted.rows_affected, 1,
        "DELETE ... WHERE finds the block's own update"
    );
    assert_eq!(n_in(&mut session, "c").await, None);
    run(&mut session, "COMMIT").await;
    assert_eq!(published_ids(&db).await, ["a", "b"]);
}

#[tokio::test]
async fn another_session_reads_published_state_only() {
    let db = open_mem().await;
    seed(&db).await;
    let mut writer = db.session();
    run(&mut writer, "BEGIN").await;
    run(&mut writer, "INSERT INTO docs (id, n) VALUES ('c', 3)").await;
    run(&mut writer, "UPDATE docs SET n = 20 WHERE id = 'b'").await;
    run(&mut writer, "DELETE FROM docs WHERE id = 'a'").await;

    let mut reader = db.session();
    assert_eq!(
        ids(&run(&mut reader, "SELECT id FROM docs ORDER BY id").await),
        ["a", "b"]
    );
    assert_eq!(n_in(&mut reader, "b").await, Some(Value::Integer(2)));
    assert_eq!(n_in(&mut reader, "c").await, None);
    assert_eq!(
        sql(&db, "SELECT n FROM docs WHERE id = 'a'").await.rows,
        vec![vec![Value::Integer(1)]]
    );

    run(&mut writer, "COMMIT").await;
    assert_eq!(
        ids(&run(&mut reader, "SELECT id FROM docs ORDER BY id").await),
        ["b", "c"]
    );
}

#[tokio::test]
async fn reads_of_an_untouched_collection_see_published_rows() {
    let db = open_mem().await;
    seed(&db).await;
    sql(&db, "CREATE COLLECTION notes").await;
    sql(&db, "INSERT INTO notes (id, n) VALUES ('x', 9)").await;
    let mut session = db.session();
    run(&mut session, "BEGIN").await;
    run(&mut session, "INSERT INTO docs (id, n) VALUES ('c', 3)").await;
    let notes = run(&mut session, "SELECT id FROM notes ORDER BY id").await;
    assert_eq!(ids(&notes), ["x"]);
    run(&mut session, "ROLLBACK").await;
}
