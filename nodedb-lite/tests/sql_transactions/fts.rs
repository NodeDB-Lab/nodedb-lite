// SPDX-License-Identifier: Apache-2.0
//! Text search inside a block reads the block's staged text. Own inserts
//! and updates match, own deletes do not, and an updated row matches its new
//! text only. Hybrid search fuses the staged text and the staged vectors.

use nodedb_types::value::Value;

use super::support::{ids, open_disk, open_mem, run, sql};
use nodedb_lite::{LiteSession, NodeDbLite, StorageEngine};

/// Create collection `notes` with rows `a` (`alpha rust`) and `b` (`beta python`).
async fn seed_notes<S: StorageEngine>(db: &NodeDbLite<S>) {
    sql(db, "CREATE COLLECTION notes").await;
    sql(
        db,
        "INSERT INTO notes (id, body) VALUES ('a', 'alpha rust'), ('b', 'beta python')",
    )
    .await;
}

fn matching(word: &str) -> String {
    format!("SELECT id FROM notes WHERE text_match(body, '{word}')")
}

async fn matches_in<S: StorageEngine>(session: &mut LiteSession<'_, S>, word: &str) -> Vec<String> {
    let mut found = ids(&run(session, &matching(word)).await);
    found.sort();
    found
}

async fn published_matches<S: StorageEngine>(db: &NodeDbLite<S>, word: &str) -> Vec<String> {
    let mut found = ids(&sql(db, &matching(word)).await);
    found.sort();
    found
}

#[tokio::test]
async fn an_own_insert_matches_inside_the_block() {
    let db = open_mem().await;
    seed_notes(&db).await;
    let mut session = db.session();
    run(&mut session, "BEGIN").await;
    run(
        &mut session,
        "INSERT INTO notes (id, body) VALUES ('c', 'gamma lisp')",
    )
    .await;
    run(
        &mut session,
        "INSERT INTO notes (id, body) VALUES ('d', 'alpha go')",
    )
    .await;
    assert_eq!(matches_in(&mut session, "gamma").await, ["c"]);
    // A staged row competes with the indexed rows under the same query.
    assert_eq!(matches_in(&mut session, "alpha").await, ["a", "d"]);
    // Readers outside the block read the published index.
    assert!(published_matches(&db, "gamma").await.is_empty());
    run(&mut session, "ROLLBACK").await;
}

#[tokio::test]
async fn an_own_delete_is_hidden_and_rollback_restores_it() {
    let db = open_mem().await;
    seed_notes(&db).await;
    let mut session = db.session();
    run(&mut session, "BEGIN").await;
    run(&mut session, "DELETE FROM notes WHERE id = 'a'").await;
    assert!(matches_in(&mut session, "alpha").await.is_empty());
    assert_eq!(matches_in(&mut session, "beta").await, ["b"]);
    run(&mut session, "ROLLBACK").await;
    assert_eq!(matches_in(&mut session, "alpha").await, ["a"]);
}

#[tokio::test]
async fn an_update_matches_its_new_text_only() {
    let db = open_mem().await;
    seed_notes(&db).await;
    let mut session = db.session();
    run(&mut session, "BEGIN").await;
    run(
        &mut session,
        "UPDATE notes SET body = 'delta go' WHERE id = 'b'",
    )
    .await;
    assert!(matches_in(&mut session, "beta").await.is_empty());
    assert_eq!(matches_in(&mut session, "delta").await, ["b"]);
    assert_eq!(published_matches(&db, "beta").await, ["b"]);
    run(&mut session, "COMMIT").await;
    assert!(published_matches(&db, "beta").await.is_empty());
    assert_eq!(published_matches(&db, "delta").await, ["b"]);
}

#[tokio::test]
async fn committed_text_survives_reopen() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("fts.pagedb");
    {
        let db = open_disk(&path).await;
        seed_notes(&db).await;
        let mut session = db.session();
        run(&mut session, "BEGIN").await;
        run(
            &mut session,
            "INSERT INTO notes (id, body) VALUES ('c', 'gamma lisp')",
        )
        .await;
        run(&mut session, "DELETE FROM notes WHERE id = 'a'").await;
        run(&mut session, "COMMIT").await;
        assert_eq!(published_matches(&db, "gamma").await, ["c"]);
        drop(session);
        db.shutdown().await;
    }
    let db = open_disk(&path).await;
    assert_eq!(published_matches(&db, "gamma").await, ["c"]);
    assert!(published_matches(&db, "alpha").await.is_empty());
}

/// Create strict collection `hy` with text and vectors: row 1 holds
/// `alpha` at `[0, 1]`, row 2 holds `beta` at `[1, 1]`.
async fn seed_hybrid<S: StorageEngine>(db: &NodeDbLite<S>) {
    sql(
        db,
        "CREATE COLLECTION hy (id BIGINT NOT NULL PRIMARY KEY, body TEXT, emb VECTOR(2)) \
         WITH storage = 'strict'",
    )
    .await;
    sql(
        db,
        "INSERT INTO hy (id, body, emb) VALUES (1, 'alpha', ARRAY[0.0, 1.0]), \
         (2, 'beta', ARRAY[1.0, 1.0])",
    )
    .await;
}

const HYBRID: &str = "SELECT id, rrf_score(vector_distance(emb, ARRAY[1.0, 0.0]), \
                      bm25_score(body, 'gamma')) AS s FROM hy ORDER BY s DESC LIMIT 3";

fn first_ids(rows: Vec<Vec<Value>>) -> Vec<Value> {
    rows.into_iter().map(|mut row| row.remove(0)).collect()
}

#[tokio::test]
async fn hybrid_search_fuses_both_staged_sides() {
    let db = open_mem().await;
    seed_hybrid(&db).await;
    let before = first_ids(sql(&db, HYBRID).await.rows);
    let mut session = db.session();
    run(&mut session, "BEGIN").await;
    // The own row is the nearest vector and the only `gamma` text.
    run(
        &mut session,
        "INSERT INTO hy (id, body, emb) VALUES (3, 'gamma', ARRAY[1.0, 0.0])",
    )
    .await;
    // The deleted row leaves both legs.
    run(&mut session, "DELETE FROM hy WHERE id = 1").await;
    let inside = first_ids(run(&mut session, HYBRID).await.rows);
    assert_eq!(inside.len(), 2, "{inside:?}");
    assert!(!before.contains(&inside[0]), "{before:?} {inside:?}");
    assert_eq!(first_ids(sql(&db, HYBRID).await.rows), before);
    run(&mut session, "COMMIT").await;
    assert_eq!(first_ids(sql(&db, HYBRID).await.rows), inside);
}
