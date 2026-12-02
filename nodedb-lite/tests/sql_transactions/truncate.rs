// SPDX-License-Identifier: Apache-2.0
//! TRUNCATE inside a block stages a cleared collection. Reads of the block
//! see it empty plus the block's later writes. COMMIT applies it with the
//! block's other writes. ROLLBACK and ROLLBACK TO SAVEPOINT restore it.

use nodedb_lite::sequence::LiteSequenceDef;
use nodedb_lite::{NodeDbLite, StorageEngine};

use super::support::{ids, open_disk, open_mem, published_ids, run, seed, sql};

/// Create every truncatable family, each with two rows.
async fn seed_families<S: StorageEngine>(db: &NodeDbLite<S>) {
    seed(db).await;
    sql(
        db,
        "CREATE COLLECTION typed (id TEXT NOT NULL PRIMARY KEY, n INT) WITH storage = 'strict'",
    )
    .await;
    sql(db, "INSERT INTO typed (id, n) VALUES ('a', 1), ('b', 2)").await;
    sql(
        db,
        "CREATE COLLECTION cols (id TEXT PRIMARY KEY, n BIGINT) WITH (engine='columnar')",
    )
    .await;
    sql(db, "INSERT INTO cols (id, n) VALUES ('a', 1), ('b', 2)").await;
    sql(
        db,
        "CREATE COLLECTION cache (id TEXT PRIMARY KEY, label TEXT) WITH (engine='kv')",
    )
    .await;
    sql(
        db,
        "INSERT INTO cache (id, label) VALUES ('a', 'x'), ('b', 'y')",
    )
    .await;
}

const FAMILIES: [&str; 4] = ["docs", "typed", "cols", "cache"];

async fn published<S: StorageEngine>(db: &NodeDbLite<S>, collection: &str) -> Vec<String> {
    ids(&sql(db, &format!("SELECT id FROM {collection} ORDER BY id")).await)
}

#[tokio::test]
async fn a_truncate_reads_empty_then_own_writes_and_commits() {
    let db = open_mem().await;
    seed_families(&db).await;
    let mut session = db.session();
    run(&mut session, "BEGIN").await;
    for collection in FAMILIES {
        run(&mut session, &format!("TRUNCATE {collection}")).await;
        let scan = format!("SELECT id FROM {collection} ORDER BY id");
        assert!(
            ids(&run(&mut session, &scan).await).is_empty(),
            "{collection}"
        );
    }
    run(&mut session, "INSERT INTO docs (id, n) VALUES ('c', 3)").await;
    run(&mut session, "INSERT INTO typed (id, n) VALUES ('c', 3)").await;
    run(&mut session, "INSERT INTO cols (id, n) VALUES ('c', 3)").await;
    run(
        &mut session,
        "INSERT INTO cache (id, label) VALUES ('c', 'z')",
    )
    .await;
    for collection in FAMILIES {
        let scan = format!("SELECT id FROM {collection} ORDER BY id");
        assert_eq!(ids(&run(&mut session, &scan).await), ["c"], "{collection}");
        // Other sessions see the published rows until COMMIT.
        assert_eq!(published(&db, collection).await, ["a", "b"], "{collection}");
    }
    run(&mut session, "COMMIT").await;
    for collection in FAMILIES {
        assert_eq!(published(&db, collection).await, ["c"], "{collection}");
    }
}

#[tokio::test]
async fn a_rollback_restores_every_truncated_collection() {
    let db = open_mem().await;
    seed_families(&db).await;
    let mut session = db.session();
    run(&mut session, "BEGIN").await;
    for collection in FAMILIES {
        run(&mut session, &format!("TRUNCATE {collection}")).await;
    }
    run(&mut session, "ROLLBACK").await;
    for collection in FAMILIES {
        assert_eq!(published(&db, collection).await, ["a", "b"], "{collection}");
    }
}

#[tokio::test]
async fn a_rollback_to_a_savepoint_drops_a_later_truncate() {
    let db = open_mem().await;
    seed_families(&db).await;
    let mut session = db.session();
    run(&mut session, "BEGIN").await;
    run(&mut session, "INSERT INTO docs (id, n) VALUES ('c', 3)").await;
    run(&mut session, "SAVEPOINT before").await;
    for collection in FAMILIES {
        run(&mut session, &format!("TRUNCATE {collection}")).await;
    }
    run(&mut session, "ROLLBACK TO SAVEPOINT before").await;
    let docs = ids(&run(&mut session, "SELECT id FROM docs ORDER BY id").await);
    assert_eq!(docs, ["a", "b", "c"]);
    for collection in ["typed", "cols", "cache"] {
        let scan = format!("SELECT id FROM {collection} ORDER BY id");
        assert_eq!(
            ids(&run(&mut session, &scan).await),
            ["a", "b"],
            "{collection}"
        );
    }
    run(&mut session, "COMMIT").await;
    assert_eq!(published_ids(&db).await, ["a", "b", "c"]);
    assert_eq!(published(&db, "cols").await, ["a", "b"]);
}

#[tokio::test]
async fn a_committed_truncate_survives_reopen() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("truncated.pagedb");
    {
        let db = open_disk(&path).await;
        seed_families(&db).await;
        let mut session = db.session();
        run(&mut session, "BEGIN").await;
        for collection in FAMILIES {
            run(&mut session, &format!("TRUNCATE {collection}")).await;
        }
        run(&mut session, "INSERT INTO cols (id, n) VALUES ('c', 3)").await;
        run(&mut session, "COMMIT").await;
        drop(session);
        db.shutdown().await;
    }
    let db = open_disk(&path).await;
    assert!(published(&db, "docs").await.is_empty());
    assert!(published(&db, "typed").await.is_empty());
    assert!(published(&db, "cache").await.is_empty());
    assert_eq!(published(&db, "cols").await, ["c"]);
}

/// Register sequence `docs_id_seq` of `docs` and draw it to 3.
fn draw_sequence<S: StorageEngine>(db: &NodeDbLite<S>) {
    db.sequences().register(LiteSequenceDef {
        name: "docs_id_seq".into(),
        start_value: 1,
        increment: 1,
        min_value: 1,
        max_value: i64::MAX,
        cycle: false,
    });
    for _ in 0..3 {
        db.sequences().nextval("docs_id_seq").expect("nextval");
    }
}

#[tokio::test]
async fn restart_identity_applies_only_at_commit() {
    let db = open_mem().await;
    seed(&db).await;
    draw_sequence(&db);
    let mut session = db.session();
    run(&mut session, "BEGIN").await;
    run(&mut session, "TRUNCATE docs RESTART IDENTITY").await;
    // Inside the block the sequence keeps counting, as on Origin.
    assert_eq!(db.sequences().nextval("docs_id_seq").expect("nextval"), 4);
    run(&mut session, "COMMIT").await;
    assert_eq!(
        db.sequences().nextval("docs_id_seq").expect("nextval"),
        1,
        "COMMIT restarts the sequence"
    );
    assert!(published_ids(&db).await.is_empty());
}

#[tokio::test]
async fn a_rolled_back_restart_identity_keeps_the_sequence() {
    let db = open_mem().await;
    seed(&db).await;
    draw_sequence(&db);
    let mut session = db.session();
    run(&mut session, "BEGIN").await;
    run(&mut session, "TRUNCATE docs RESTART IDENTITY").await;
    run(&mut session, "ROLLBACK").await;
    assert_eq!(db.sequences().nextval("docs_id_seq").expect("nextval"), 4);
    assert_eq!(published_ids(&db).await, ["a", "b"]);
}
