// SPDX-License-Identifier: Apache-2.0
//! Reads of a block over joins, secondary indexes, vector filters and
//! columnar text see the block's own writes. Readers outside the block see
//! the published rows.

use nodedb_types::value::Value;

use super::support::{ids, open_mem, run, seed, sql};

#[tokio::test]
async fn a_join_reads_own_rows_on_both_sides() {
    let db = open_mem().await;
    seed(&db).await;
    sql(&db, "CREATE COLLECTION tags").await;
    sql(
        &db,
        "INSERT INTO tags (id, doc, tag) VALUES ('t1', 'a', 'x')",
    )
    .await;
    let mut session = db.session();
    run(&mut session, "BEGIN").await;
    run(&mut session, "INSERT INTO docs (id, n) VALUES ('c', 3)").await;
    run(
        &mut session,
        "INSERT INTO tags (id, doc, tag) VALUES ('t2', 'c', 'y')",
    )
    .await;
    run(&mut session, "DELETE FROM tags WHERE id = 't1'").await;
    let join = "SELECT d.id AS id FROM docs d JOIN tags t ON d.id = t.doc ORDER BY d.id";
    assert_eq!(ids(&run(&mut session, join).await), ["c"]);
    assert_eq!(ids(&sql(&db, join).await), ["a"]);
    run(&mut session, "ROLLBACK").await;
    assert_eq!(ids(&sql(&db, join).await), ["a"]);
}

#[tokio::test]
async fn an_index_lookup_reads_own_rows_and_commits() {
    let db = open_mem().await;
    seed(&db).await;
    sql(&db, "CREATE INDEX docs_n ON docs (n)").await;
    let mut session = db.session();
    run(&mut session, "BEGIN").await;
    run(&mut session, "UPDATE docs SET n = 7 WHERE id = 'a'").await;
    run(&mut session, "INSERT INTO docs (id, n) VALUES ('c', 7)").await;
    let lookup = "SELECT id FROM docs WHERE n = 7 ORDER BY id";
    assert_eq!(ids(&run(&mut session, lookup).await), ["a", "c"]);
    let old = "SELECT id FROM docs WHERE n = 1";
    assert!(ids(&run(&mut session, old).await).is_empty());
    assert!(ids(&sql(&db, lookup).await).is_empty());
    run(&mut session, "COMMIT").await;
    assert_eq!(ids(&sql(&db, lookup).await), ["a", "c"]);
}

#[tokio::test]
async fn a_filtered_vector_search_judges_own_rows_by_their_staged_fields() {
    let db = open_mem().await;
    sql(
        &db,
        "CREATE COLLECTION items (id BIGINT NOT NULL PRIMARY KEY, kind TEXT, emb VECTOR(2)) \
         WITH storage = 'strict'",
    )
    .await;
    sql(
        &db,
        "INSERT INTO items (id, kind, emb) VALUES (1, 'a', ARRAY[0.0, 1.0]), \
         (2, 'b', ARRAY[1.0, 1.0])",
    )
    .await;
    let mut session = db.session();
    run(&mut session, "BEGIN").await;
    // Row 2 moves into kind 'a' without a new vector.
    run(&mut session, "UPDATE items SET kind = 'a' WHERE id = 2").await;
    run(&mut session, "UPDATE items SET kind = 'b' WHERE id = 1").await;
    let search = "SELECT id FROM items WHERE kind = 'a' \
                  ORDER BY vector_distance(emb, ARRAY[0.0, 1.0]) LIMIT 3";
    let own: Vec<Value> = run(&mut session, search)
        .await
        .rows
        .into_iter()
        .map(|mut row| row.remove(0))
        .collect();
    assert_eq!(own, [Value::Integer(2)]);
    let live: Vec<Value> = sql(&db, search)
        .await
        .rows
        .into_iter()
        .map(|mut row| row.remove(0))
        .collect();
    assert_eq!(live, [Value::Integer(1)]);
    run(&mut session, "ROLLBACK").await;
}

#[tokio::test]
async fn columnar_text_matches_own_rows() {
    let db = open_mem().await;
    sql(
        &db,
        "CREATE COLLECTION logs (id TEXT PRIMARY KEY, line TEXT) WITH (engine='columnar')",
    )
    .await;
    // Lite indexes the text columns of a columnar collection on every write.
    sql(&db, "INSERT INTO logs (id, line) VALUES ('a', 'disk full')").await;
    let mut session = db.session();
    run(&mut session, "BEGIN").await;
    run(
        &mut session,
        "INSERT INTO logs (id, line) VALUES ('b', 'disk slow')",
    )
    .await;
    run(&mut session, "DELETE FROM logs WHERE id = 'a'").await;
    let search = "SELECT id FROM logs WHERE text_match(line, 'disk')";
    assert_eq!(ids(&run(&mut session, search).await), ["b"]);
    assert_eq!(ids(&sql(&db, search).await), ["a"]);
    run(&mut session, "COMMIT").await;
    assert_eq!(ids(&sql(&db, search).await), ["b"]);
}
