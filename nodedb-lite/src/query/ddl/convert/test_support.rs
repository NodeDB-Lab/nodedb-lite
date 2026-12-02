// SPDX-License-Identifier: Apache-2.0
//! Fixtures and probes the conversion tests share.
//!
//! A probe reads the live R-trees, vector graphs and text index, so a
//! test sees what a search answers.

use std::path::Path;
use std::sync::Arc;

use nodedb_client::NodeDb;
use nodedb_types::BoundingBox;
use nodedb_types::geometry::{Geometry, SridGeometry};
use nodedb_types::text_search::TextSearchParams;
use nodedb_types::value::Value;

use crate::engine::vector::VectorIndexKey;
use crate::storage::engine::StorageEngine;
use crate::{Encryption, NodeDbLite, PagedbStorageDefault};

pub(super) type Db = NodeDbLite<PagedbStorageDefault>;

/// A strict collection with a text, a GEOMETRY and a VECTOR column.
pub(super) const STRICT_TABLE: &str = "CREATE COLLECTION places \
    (id BIGINT NOT NULL PRIMARY KEY, title TEXT, loc GEOMETRY, emb VECTOR(2)) \
    WITH storage = 'strict'";

pub(super) async fn open(path: &Path) -> Arc<Db> {
    let storage = PagedbStorageDefault::open(path, Encryption::Plaintext)
        .await
        .expect("open storage");
    NodeDbLite::open(storage).await.expect("open db")
}

pub(super) async fn sql<S: StorageEngine>(db: &NodeDbLite<S>, statement: &str) {
    db.execute_sql(statement, &[])
        .await
        .unwrap_or_else(|error| panic!("{statement}: {error}"));
}

pub(super) fn geometry(at: f64) -> SridGeometry {
    SridGeometry::wgs84(Geometry::point(at, at))
}

pub(super) fn vector(emb: [f32; 2]) -> Value {
    Value::Array(emb.iter().map(|x| Value::Float(f64::from(*x))).collect())
}

/// The strict row `id` titled `title` at `(at, at)` with vector `emb`.
pub(super) fn place(id: i64, title: Option<&str>, at: f64, emb: [f32; 2]) -> Vec<Value> {
    vec![
        Value::Integer(id),
        title.map_or(Value::Null, |title| Value::String(title.into())),
        Value::Geometry(geometry(at)),
        vector(emb),
    ]
}

/// Two strict rows, each with a geometry, a vector and a title.
pub(super) async fn seed_strict<S: StorageEngine>(db: &NodeDbLite<S>) {
    sql(db, STRICT_TABLE).await;
    db.strict_insert("places", &place(1, Some("rust guide"), 10.0, [1.0, 0.0]))
        .await
        .expect("insert 1");
    db.strict_insert("places", &place(2, None, 50.0, [0.0, 1.0]))
        .await
        .expect("insert 2");
}

/// The storage ids of the strict rows 1 and 2 of `collection`.
pub(super) fn strict_ids<S: StorageEngine>(db: &NodeDbLite<S>, collection: &str) -> Vec<String> {
    [1, 2]
        .map(|id| {
            db.strict
                .storage_id_for_key(collection, &Value::Integer(id))
                .expect("strict id")
        })
        .to_vec()
}

/// The ids of the `loc` R-tree entries of `collection` near `(at, at)`.
pub(super) fn spatial_hits<S: StorageEngine>(
    db: &NodeDbLite<S>,
    collection: &str,
    at: f64,
) -> Vec<String> {
    let spatial = db.spatial.lock().expect("spatial lock");
    let bbox = BoundingBox::new(at - 1.0, at - 1.0, at + 1.0, at + 1.0);
    spatial
        .search(collection, "loc", &bbox)
        .into_iter()
        .filter_map(|entry| spatial.doc_id_for_entry(entry.id).map(str::to_string))
        .collect()
}

/// The sorted ids of every live node of the `emb` index of `collection`.
pub(super) fn vector_ids<S: StorageEngine>(db: &NodeDbLite<S>, collection: &str) -> Vec<String> {
    let key = VectorIndexKey::new(collection, "emb");
    let indices = db.vector_state.hnsw_indices.lock().expect("hnsw lock");
    let Some(index) = indices.get(&key) else {
        return Vec::new();
    };
    let ids = db.vector_state.vector_id_map.lock().expect("id map lock");
    let mut found: Vec<String> = index
        .search(&[1.0, 0.0], 10, 64)
        .expect("search")
        .into_iter()
        .filter_map(|hit| ids.doc_id(&key, hit.id).map(str::to_owned))
        .collect();
    found.sort();
    found
}

/// The ids of the text hits for `rust` in `collection`.
pub(super) async fn text_ids<S: StorageEngine>(
    db: &NodeDbLite<S>,
    collection: &str,
) -> Vec<String> {
    db.text_search(
        collection,
        "",
        "rust",
        10,
        TextSearchParams::default(),
        None,
    )
    .await
    .expect("text_search")
    .into_iter()
    .map(|hit| hit.id)
    .collect()
}

/// The number of text hits for `rust` in `collection`.
pub(super) async fn text_hits<S: StorageEngine>(db: &NodeDbLite<S>, collection: &str) -> usize {
    text_ids(db, collection).await.len()
}

pub(super) async fn row_count<S: StorageEngine>(db: &NodeDbLite<S>, collection: &str) -> usize {
    db.execute_sql(&format!("SELECT id FROM {collection}"), &[])
        .await
        .expect("select")
        .rows
        .len()
}

/// The collection type the persisted meta of `collection` names.
pub(super) async fn meta_type<S: StorageEngine>(
    db: &NodeDbLite<S>,
    collection: &str,
) -> Option<String> {
    crate::nodedb::collection::ddl::load_persisted_collection_metas(db.storage.as_ref())
        .await
        .expect("metas")
        .remove(collection)
        .map(|meta| meta.collection_type)
}

pub(super) fn sorted(mut ids: Vec<String>) -> Vec<String> {
    ids.sort();
    ids
}
