// SPDX-License-Identifier: Apache-2.0
//! KV writes inside a block stage in the block's KV buffer. Reads of the
//! block merge the buffer. COMMIT persists the buffer with the block's other
//! writes in one batch.

use nodedb_client::NodeDb;
use nodedb_types::result::QueryResult;
use nodedb_types::value::Value;

use super::support::{open_disk, open_mem, published_ids, run, seed, sql};
use nodedb_lite::{LiteSession, NodeDbLite, StorageEngine};

/// Create KV collection `cache` with keys `k1` (label `a`) and `k2` (label `b`).
///
/// The column is `label`, not `value`: a lone `value` column stores a bare
/// value, which a field UPDATE refuses, as on Origin.
async fn seed_kv<S: StorageEngine>(db: &NodeDbLite<S>) {
    sql(
        db,
        "CREATE COLLECTION cache (key TEXT PRIMARY KEY, label TEXT) WITH (engine='kv')",
    )
    .await;
    sql(
        db,
        "INSERT INTO cache (key, label) VALUES ('k1', 'a'), ('k2', 'b')",
    )
    .await;
}

/// The `key` column of `result`, in row order.
fn keys(result: &QueryResult) -> Vec<String> {
    let column = result
        .columns
        .iter()
        .position(|column| column == "key")
        .expect("result has a key column");
    result
        .rows
        .iter()
        .map(|row| match &row[column] {
            Value::String(key) => key.clone(),
            other => panic!("key is {other:?}"),
        })
        .collect()
}

const SCAN: &str = "SELECT key FROM cache ORDER BY key";

async fn published_keys<S: StorageEngine>(db: &NodeDbLite<S>) -> Vec<String> {
    keys(&sql(db, SCAN).await)
}

/// The `label` of `key` read in `session`. `None` when the key is absent.
async fn value_in<S: StorageEngine>(session: &mut LiteSession<'_, S>, key: &str) -> Option<Value> {
    let result = run(
        session,
        &format!("SELECT label FROM cache WHERE key = '{key}'"),
    )
    .await;
    result.rows.into_iter().next().map(|mut row| row.remove(0))
}

#[tokio::test]
async fn commit_persists_kv_writes() {
    let db = open_mem().await;
    seed_kv(&db).await;
    let mut session = db.session();
    run(&mut session, "BEGIN").await;
    run(
        &mut session,
        "INSERT INTO cache (key, label) VALUES ('k3', 'c')",
    )
    .await;
    run(
        &mut session,
        "UPDATE cache SET label = 'z' WHERE key = 'k1'",
    )
    .await;
    assert_eq!(published_keys(&db).await, ["k1", "k2"]);
    run(&mut session, "COMMIT").await;
    assert_eq!(published_keys(&db).await, ["k1", "k2", "k3"]);
    assert_eq!(
        value_in(&mut session, "k1").await,
        Some(Value::String("z".into()))
    );
}

#[tokio::test]
async fn rollback_discards_kv_writes() {
    let db = open_mem().await;
    seed_kv(&db).await;
    let mut session = db.session();
    run(&mut session, "BEGIN").await;
    run(
        &mut session,
        "INSERT INTO cache (key, label) VALUES ('k3', 'c')",
    )
    .await;
    run(
        &mut session,
        "UPDATE cache SET label = 'z' WHERE key = 'k1'",
    )
    .await;
    run(&mut session, "DELETE FROM cache WHERE key = 'k2'").await;
    run(&mut session, "ROLLBACK").await;
    assert_eq!(published_keys(&db).await, ["k1", "k2"]);
    assert_eq!(
        value_in(&mut session, "k1").await,
        Some(Value::String("a".into()))
    );
}

#[tokio::test]
async fn own_puts_are_read_by_point_get_and_scan() {
    let db = open_mem().await;
    seed_kv(&db).await;
    let mut session = db.session();
    run(&mut session, "BEGIN").await;
    run(
        &mut session,
        "INSERT INTO cache (key, label) VALUES ('k3', 'c')",
    )
    .await;
    run(
        &mut session,
        "UPDATE cache SET label = 'z' WHERE key = 'k2'",
    )
    .await;
    assert_eq!(
        value_in(&mut session, "k3").await,
        Some(Value::String("c".into()))
    );
    assert_eq!(
        value_in(&mut session, "k2").await,
        Some(Value::String("z".into()))
    );
    assert_eq!(keys(&run(&mut session, SCAN).await), ["k1", "k2", "k3"]);
    // Readers outside the block read published state.
    assert_eq!(published_keys(&db).await, ["k1", "k2"]);
    run(&mut session, "COMMIT").await;
}

#[tokio::test]
async fn own_deletes_vanish_from_point_get_and_scan() {
    let db = open_mem().await;
    seed_kv(&db).await;
    let mut session = db.session();
    run(&mut session, "BEGIN").await;
    run(&mut session, "DELETE FROM cache WHERE key = 'k1'").await;
    assert_eq!(value_in(&mut session, "k1").await, None);
    assert_eq!(keys(&run(&mut session, SCAN).await), ["k2"]);
    // A re-insert of an own delete is a fresh row.
    run(
        &mut session,
        "INSERT INTO cache (key, label) VALUES ('k1', 'again')",
    )
    .await;
    assert_eq!(
        value_in(&mut session, "k1").await,
        Some(Value::String("again".into()))
    );
    run(&mut session, "DELETE FROM cache WHERE key = 'k1'").await;
    run(&mut session, "COMMIT").await;
    assert_eq!(published_keys(&db).await, ["k2"]);
}

#[tokio::test]
async fn rollback_to_a_savepoint_restores_the_kv_buffer() {
    let db = open_mem().await;
    seed_kv(&db).await;
    let mut session = db.session();
    run(&mut session, "BEGIN").await;
    run(
        &mut session,
        "INSERT INTO cache (key, label) VALUES ('k3', 'c')",
    )
    .await;
    run(&mut session, "SAVEPOINT s1").await;
    run(
        &mut session,
        "INSERT INTO cache (key, label) VALUES ('k4', 'd')",
    )
    .await;
    run(&mut session, "DELETE FROM cache WHERE key = 'k1'").await;
    assert_eq!(keys(&run(&mut session, SCAN).await), ["k2", "k3", "k4"]);
    run(&mut session, "ROLLBACK TO SAVEPOINT s1").await;
    assert_eq!(keys(&run(&mut session, SCAN).await), ["k1", "k2", "k3"]);
    run(&mut session, "COMMIT").await;
    assert_eq!(published_keys(&db).await, ["k1", "k2", "k3"]);
}

#[tokio::test]
async fn a_kv_and_document_commit_survives_reopen() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("kv_mixed.pagedb");
    {
        let db = open_disk(&path).await;
        seed(&db).await;
        seed_kv(&db).await;
        let mut session = db.session();
        run(&mut session, "BEGIN").await;
        run(&mut session, "INSERT INTO docs (id, n) VALUES ('c', 3)").await;
        run(
            &mut session,
            "INSERT INTO cache (key, label) VALUES ('k3', 'c')",
        )
        .await;
        run(
            &mut session,
            "UPDATE cache SET label = 'z' WHERE key = 'k1'",
        )
        .await;
        run(&mut session, "DELETE FROM cache WHERE key = 'k2'").await;
        run(&mut session, "COMMIT").await;
        drop(session);
        db.shutdown().await;
    }
    let db = open_disk(&path).await;
    assert_eq!(published_ids(&db).await, ["a", "b", "c"]);
    assert_eq!(published_keys(&db).await, ["k1", "k3"]);
    assert_eq!(
        sql(&db, "SELECT label FROM cache WHERE key = 'k1'")
            .await
            .rows,
        vec![vec![Value::String("z".into())]]
    );
}

/// A field UPDATE of a bare value is refused, as Origin's `KvOp::FieldSet`
/// refuses it. A lone `value` column stores the bare form.
#[tokio::test]
async fn an_update_of_a_bare_value_is_refused_as_on_origin() {
    let db = open_mem().await;
    sql(
        &db,
        "CREATE COLLECTION bare (key TEXT PRIMARY KEY, value TEXT) WITH (engine='kv')",
    )
    .await;
    sql(&db, "INSERT INTO bare (key, value) VALUES ('k1', 'a')").await;
    let error = db
        .execute_sql("UPDATE bare SET value = 'z' WHERE key = 'k1'", &[])
        .await
        .expect_err("a field UPDATE of a bare value is refused");
    assert!(error.to_string().contains("bare value"), "{error}");
}
