// SPDX-License-Identifier: Apache-2.0
//! Vector writes inside a block stage their vector changes. A vector search
//! inside the block merges them: an own vector ranks by its exact distance,
//! and an own delete is excluded. The live index changes only at COMMIT.

use std::path::Path;
use std::sync::Arc;

use nodedb_lite::nodedb::CollectionMeta;
use nodedb_lite::{Encryption, LiteSession, NodeDbLite, PagedbStorageDefault, StorageEngine};
use nodedb_types::collection::CollectionType;
use nodedb_types::collection_config::{PartitionStrategy, PrimaryEngine, VectorPrimaryConfig};
use nodedb_types::sync::wire::CollectionDescriptor;
use nodedb_types::value::Value;
use nodedb_types::{DatabaseId, Namespace};

use super::support::{open_disk, open_mem, run, sql};

/// Create strict collection `items` with rows 1 at `[0, 1]` and 2 at `[1, 1]`.
async fn seed_items<S: StorageEngine>(db: &NodeDbLite<S>) {
    sql(
        db,
        "CREATE COLLECTION items (id BIGINT NOT NULL PRIMARY KEY, emb VECTOR(2)) \
         WITH storage = 'strict'",
    )
    .await;
    sql(
        db,
        "INSERT INTO items (id, emb) VALUES (1, ARRAY[0.0, 1.0]), (2, ARRAY[1.0, 1.0])",
    )
    .await;
}

/// The nearest hits of `[x, y]` in `items`, nearest first.
fn search(x: f32, y: f32) -> String {
    format!("SELECT id FROM items ORDER BY vector_distance(emb, ARRAY[{x:?}, {y:?}]) LIMIT 3")
}

/// The first column of each row of `query` read in `session`.
async fn hits_in<S: StorageEngine>(session: &mut LiteSession<'_, S>, query: &str) -> Vec<Value> {
    first_column(run(session, query).await.rows)
}

/// The first column of each row of `query` read outside any block.
async fn published_hits<S: StorageEngine>(db: &NodeDbLite<S>, query: &str) -> Vec<Value> {
    first_column(sql(db, query).await.rows)
}

fn first_column(rows: Vec<Vec<Value>>) -> Vec<Value> {
    rows.into_iter().map(|mut row| row.remove(0)).collect()
}

#[tokio::test]
async fn an_own_insert_is_found_and_ranked_by_exact_distance() {
    let db = open_mem().await;
    seed_items(&db).await;
    let before = published_hits(&db, &search(1.0, 0.0)).await;
    let mut session = db.session();
    run(&mut session, "BEGIN").await;
    run(
        &mut session,
        "INSERT INTO items (id, emb) VALUES (3, ARRAY[1.0, 0.0])",
    )
    .await;
    let inside = hits_in(&mut session, &search(1.0, 0.0)).await;
    assert_eq!(inside.len(), 3, "{inside:?}");
    // The own vector is the query itself, so it ranks first.
    assert!(!before.contains(&inside[0]), "{before:?} {inside:?}");
    assert_eq!(&inside[1..], &before[..2]);
    // The live index changes only at COMMIT.
    assert_eq!(published_hits(&db, &search(1.0, 0.0)).await, before);
    run(&mut session, "COMMIT").await;
    assert_eq!(published_hits(&db, &search(1.0, 0.0)).await, inside);
}

#[tokio::test]
async fn an_own_delete_is_excluded_from_the_search() {
    let db = open_mem().await;
    seed_items(&db).await;
    let before = published_hits(&db, &search(0.0, 1.0)).await;
    let row_one = before[0].clone();
    let mut session = db.session();
    run(&mut session, "BEGIN").await;
    run(&mut session, "DELETE FROM items WHERE id = 1").await;
    let inside = hits_in(&mut session, &search(0.0, 1.0)).await;
    assert!(!inside.contains(&row_one), "{inside:?}");
    assert_eq!(inside.len(), 1, "{inside:?}");
    run(&mut session, "COMMIT").await;
    assert_eq!(published_hits(&db, &search(0.0, 1.0)).await, inside);
}

#[tokio::test]
async fn rollback_leaves_the_index_unchanged() {
    let db = open_mem().await;
    seed_items(&db).await;
    let before = published_hits(&db, &search(1.0, 0.0)).await;
    let mut session = db.session();
    run(&mut session, "BEGIN").await;
    run(
        &mut session,
        "INSERT INTO items (id, emb) VALUES (3, ARRAY[1.0, 0.0])",
    )
    .await;
    run(&mut session, "DELETE FROM items WHERE id = 2").await;
    run(
        &mut session,
        "UPDATE items SET emb = ARRAY[5.0, 5.0] WHERE id = 1",
    )
    .await;
    run(&mut session, "ROLLBACK").await;
    assert_eq!(published_hits(&db, &search(1.0, 0.0)).await, before);
}

#[tokio::test]
async fn a_rollback_to_a_savepoint_drops_the_later_vectors() {
    let db = open_mem().await;
    seed_items(&db).await;
    let before = published_hits(&db, &search(1.0, 0.0)).await;
    let mut session = db.session();
    run(&mut session, "BEGIN").await;
    run(&mut session, "SAVEPOINT s1").await;
    run(
        &mut session,
        "INSERT INTO items (id, emb) VALUES (3, ARRAY[1.0, 0.0])",
    )
    .await;
    run(&mut session, "ROLLBACK TO SAVEPOINT s1").await;
    assert_eq!(hits_in(&mut session, &search(1.0, 0.0)).await, before);
    run(&mut session, "COMMIT").await;
    assert_eq!(published_hits(&db, &search(1.0, 0.0)).await, before);
}

#[tokio::test]
async fn a_committed_strict_vector_survives_reopen() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("vector_strict.pagedb");
    let inside = {
        let db = open_disk(&path).await;
        seed_items(&db).await;
        let mut session = db.session();
        run(&mut session, "BEGIN").await;
        run(
            &mut session,
            "INSERT INTO items (id, emb) VALUES (3, ARRAY[1.0, 0.0])",
        )
        .await;
        let inside = hits_in(&mut session, &search(1.0, 0.0)).await;
        run(&mut session, "COMMIT").await;
        drop(session);
        db.shutdown().await;
        inside
    };
    let db = open_disk(&path).await;
    assert_eq!(published_hits(&db, &search(1.0, 0.0)).await, inside);
    assert_eq!(
        sql(&db, "SELECT id FROM items ORDER BY id")
            .await
            .rows
            .len(),
        3
    );
}

/// Open the database at `path` with collection `vp` declared vector-primary
/// on `embedding`, as an inbound schema announcement declares it.
async fn open_vector_primary(path: &Path) -> Arc<NodeDbLite<PagedbStorageDefault>> {
    let storage = PagedbStorageDefault::open(path, Encryption::Plaintext)
        .await
        .expect("on-disk storage");
    let fields = vec![
        ("id".to_owned(), "string".to_owned()),
        ("embedding".to_owned(), "vector".to_owned()),
    ];
    let descriptor = CollectionDescriptor {
        tenant_id: 0,
        database_id: DatabaseId::DEFAULT,
        name: "vp".into(),
        collection_type: CollectionType::document(),
        bitemporal: false,
        crdt: false,
        fields: fields.clone(),
        primary: PrimaryEngine::Vector,
        vector_primary: Some(VectorPrimaryConfig {
            vector_field: "embedding".into(),
            dim: 2,
            ..Default::default()
        }),
        partition_strategy: PartitionStrategy::CollectionHomed,
        declared_primary_key: vec!["id".into()],
        descriptor_version: 1,
        added_columns: Vec::new(),
    };
    let meta = CollectionMeta {
        name: "vp".into(),
        collection_type: "document".into(),
        created_at_ms: 0,
        fields,
        config_json: None,
        descriptor_json: Some(sonic_rs::to_string(&descriptor).expect("descriptor json")),
        bitemporal: false,
        crdt: false,
        descriptor_version: 1,
        type_guards: Vec::new(),
    };
    storage
        .put(
            Namespace::Meta,
            b"collection:vp",
            &sonic_rs::to_vec(&meta).expect("meta json"),
        )
        .await
        .expect("declare vp");
    NodeDbLite::open(storage).await.expect("open database")
}

const VP_SEARCH: &str =
    "SELECT id FROM vp ORDER BY vector_distance(embedding, ARRAY[1.0, 0.0]) LIMIT 3";

#[tokio::test]
async fn a_vector_primary_block_searches_its_vectors_and_survives_reopen() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("vector_primary.pagedb");
    {
        let db = open_vector_primary(&path).await;
        sql(
            &db,
            "INSERT INTO vp (id, embedding) VALUES ('far', ARRAY[0.0, 1.0])",
        )
        .await;
        let mut session = db.session();
        run(&mut session, "BEGIN").await;
        run(
            &mut session,
            "INSERT INTO vp (id, embedding) VALUES ('near', ARRAY[1.0, 0.0])",
        )
        .await;
        run(&mut session, "DELETE FROM vp WHERE id = 'far'").await;
        assert_eq!(
            hits_in(&mut session, VP_SEARCH).await,
            [Value::String("near".into())]
        );
        assert_eq!(
            published_hits(&db, VP_SEARCH).await,
            [Value::String("far".into())]
        );
        run(&mut session, "COMMIT").await;
        drop(session);
        db.shutdown().await;
    }
    let db = open_disk(&path).await;
    assert_eq!(
        published_hits(&db, VP_SEARCH).await,
        [Value::String("near".into())]
    );
}
