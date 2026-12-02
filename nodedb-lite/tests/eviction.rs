//! Shape eviction tests — memory pressure triggers collection eviction,
//! data survives in storage, lazy reload on next access.

use nodedb_client::NodeDb;
use nodedb_lite::{Encryption, NodeDbLite, PagedbStorageDefault, PagedbStorageMem};

async fn open_db_with_budget(budget: usize) -> std::sync::Arc<NodeDbLite<PagedbStorageMem>> {
    let storage = PagedbStorageMem::open_in_memory().await.unwrap();
    NodeDbLite::open_with_budget(storage, budget).await.unwrap()
}

#[tokio::test]
async fn evict_collection_persists_and_removes_from_memory() {
    let db = open_db_with_budget(100 * 1024 * 1024).await;

    // Insert vectors into two collections.
    let vecs_a: Vec<(String, Vec<f32>)> = (0..100)
        .map(|i| {
            let emb: Vec<f32> = (0..16).map(|d| ((i * 16 + d) as f32) * 0.01).collect();
            (format!("a{i}"), emb)
        })
        .collect();
    let refs_a: Vec<(&str, &[f32])> = vecs_a
        .iter()
        .map(|(id, e)| (id.as_str(), e.as_slice()))
        .collect();
    db.batch_vector_insert("coll_a", &refs_a).await.unwrap();

    let vecs_b: Vec<(String, Vec<f32>)> = (0..50)
        .map(|i| {
            let emb: Vec<f32> = (0..16).map(|d| ((i * 16 + d) as f32) * 0.02).collect();
            (format!("b{i}"), emb)
        })
        .collect();
    let refs_b: Vec<(&str, &[f32])> = vecs_b
        .iter()
        .map(|(id, e)| (id.as_str(), e.as_slice()))
        .collect();
    db.batch_vector_insert("coll_b", &refs_b).await.unwrap();

    // Both loaded.
    let loaded = db.loaded_collections().unwrap();
    assert_eq!(loaded.len(), 2);

    // Evict 1 collection.
    let evicted = db.evict_collections(1).await.unwrap();
    assert_eq!(evicted, 1);

    let loaded = db.loaded_collections().unwrap();
    assert_eq!(loaded.len(), 1);
}

#[tokio::test]
async fn evicted_collection_lazily_reloads_on_search() {
    let db = open_db_with_budget(100 * 1024 * 1024).await;

    // Insert vectors.
    let vecs: Vec<(String, Vec<f32>)> = (0..50)
        .map(|i| {
            let emb: Vec<f32> = (0..8).map(|d| ((i * 8 + d) as f32) * 0.01).collect();
            (format!("v{i}"), emb)
        })
        .collect();
    let refs: Vec<(&str, &[f32])> = vecs
        .iter()
        .map(|(id, e)| (id.as_str(), e.as_slice()))
        .collect();
    db.batch_vector_insert("lazy_coll", &refs).await.unwrap();

    // Flush so data is in storage.
    db.flush().await.unwrap();

    // Evict.
    let evicted = db.evict_collections(1).await.unwrap();
    assert_eq!(evicted, 1);
    assert!(db.loaded_collections().unwrap().is_empty());

    // Search — should lazily reload from storage.
    let query: Vec<f32> = (0..8).map(|d| (d as f32) * 0.01).collect();
    let results = db
        .vector_search("lazy_coll", &query, 5, None, None)
        .await
        .unwrap();
    assert!(!results.is_empty(), "search should work after lazy reload");

    // Collection should be loaded again.
    assert!(
        db.loaded_collections()
            .unwrap()
            .contains(&"lazy_coll".to_string())
    );
}

/// One batch of `count` distinct `dim`-wide vectors, ids prefixed by `batch`.
fn pressure_batch(batch: usize, count: usize, dim: usize) -> Vec<(String, Vec<f32>)> {
    (0..count)
        .map(|i| {
            let seed = batch * count + i;
            let emb = (0..dim)
                .map(|d| ((seed * 31 + d * 7) % 1009) as f32 * 0.001 + 0.001)
                .collect();
            (format!("b{batch}_{i}"), emb)
        })
        .collect()
}

fn as_refs(batch: &[(String, Vec<f32>)]) -> Vec<(&str, &[f32])> {
    batch
        .iter()
        .map(|(id, e)| (id.as_str(), e.as_slice()))
        .collect()
}

/// Admission refuses a write that does not fit, so admitted writes fill the
/// vector budget to its top without passing it. That level is Critical or
/// worse. `check_and_evict` then frees graph memory a later write uses.
#[tokio::test]
async fn check_and_evict_relieves_pressure_that_admitted_writes_build() {
    use nodedb_mem::{EngineId, PressureLevel};
    const DIM: usize = 256;
    const BATCH: usize = 10;
    const COLLECTIONS: usize = 8;
    let db = open_db_with_budget(10 * 1024 * 1024).await;

    let mut written = 0usize;
    let refusal = loop {
        let batch = pressure_batch(written, BATCH, DIM);
        let collection = format!("pressure_{}", written % COLLECTIONS);
        match db.batch_vector_insert(&collection, &as_refs(&batch)).await {
            Ok(()) => written += 1,
            Err(error) => break error,
        }
        assert!(written < 10_000, "admission never refused a vector write");
    };
    // Either vector admission check refuses: the Emergency-pressure gate, or the
    // reservation the write needs.
    let refusal = refusal.to_string();
    assert!(
        refusal.contains("backpressure")
            && (refusal.contains("vector preparation")
                || refusal.contains("batch vector insert rejected")),
        "the vector budget refuses the write: {refusal}"
    );
    assert!(
        written > COLLECTIONS,
        "every collection holds admitted writes"
    );

    let governor = db.governor();
    assert!(governor.total_allocated() <= governor.global_ceiling());
    assert!(governor.engine_pressure(EngineId::Vector) >= PressureLevel::Critical);
    let before = governor.budget(EngineId::Vector).allocated();

    let evicted = db.check_and_evict().await.unwrap();
    assert!(evicted > 0, "pressure at the budget top evicts a graph");
    assert!(governor.budget(EngineId::Vector).allocated() < before);
    assert_eq!(
        db.loaded_collections().unwrap().len(),
        COLLECTIONS - evicted
    );

    // The freed graph memory admits a write the full budget refused.
    let relief = pressure_batch(written, BATCH, DIM);
    db.batch_vector_insert("pressure_relief", &as_refs(&relief))
        .await
        .unwrap();
}

#[tokio::test]
async fn startup_loads_only_persisted_collections() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("lazy_start.pagedb");

    // Write data, flush, close.
    {
        let storage = PagedbStorageDefault::open(&path, Encryption::Plaintext)
            .await
            .unwrap();
        let db = NodeDbLite::open(storage).await.unwrap();

        db.batch_vector_insert("active", &[("v1", &[1.0f32, 0.0][..])])
            .await
            .unwrap();
        db.batch_vector_insert("inactive", &[("v2", &[0.0, 1.0][..])])
            .await
            .unwrap();
        db.flush().await.unwrap();
        db.shutdown().await;
    }

    // Reopen — both should be loaded from storage.
    {
        let storage = PagedbStorageDefault::open(&path, Encryption::Plaintext)
            .await
            .unwrap();
        let db = NodeDbLite::open(storage).await.unwrap();

        let loaded = db.loaded_collections().unwrap();
        assert!(
            loaded.len() >= 2,
            "both collections should load from storage"
        );
    }
}

/// The ids a wide search of `collection` returns, sorted.
async fn all_ids(db: &NodeDbLite<PagedbStorageMem>, collection: &str) -> Vec<String> {
    let mut ids: Vec<String> = db
        .vector_search(collection, &[1.0, 1.0, 0.0], 10, None, None)
        .await
        .unwrap()
        .into_iter()
        .map(|r| r.id)
        .collect();
    ids.sort();
    ids
}

/// An insert into an evicted collection loads it back first, so the vectors
/// it held stay searchable beside the new one.
#[tokio::test]
async fn insert_into_an_evicted_collection_keeps_its_vectors() {
    let db = open_db_with_budget(100 * 1024 * 1024).await;
    db.vector_insert("evict_ins", "old", &[1.0, 0.0, 0.0], None)
        .await
        .unwrap();
    assert_eq!(db.evict_collections(1).await.unwrap(), 1);
    assert!(db.loaded_collections().unwrap().is_empty());

    db.vector_insert("evict_ins", "new", &[0.0, 1.0, 0.0], None)
        .await
        .unwrap();

    assert_eq!(all_ids(&db, "evict_ins").await, vec!["new", "old"]);
    let nearest = db
        .vector_search("evict_ins", &[1.0, 0.0, 0.0], 1, None, None)
        .await
        .unwrap();
    assert_eq!(nearest[0].id, "old");
}

/// A delete from an evicted collection loads it back first, so the deleted
/// vector does not return with the stored index.
#[tokio::test]
async fn delete_from_an_evicted_collection_stays_deleted() {
    let db = open_db_with_budget(100 * 1024 * 1024).await;
    db.vector_insert("evict_del", "gone", &[1.0, 0.0, 0.0], None)
        .await
        .unwrap();
    db.vector_insert("evict_del", "kept", &[0.0, 1.0, 0.0], None)
        .await
        .unwrap();
    assert_eq!(db.evict_collections(1).await.unwrap(), 1);

    db.vector_delete("evict_del", "gone").await.unwrap();

    assert_eq!(all_ids(&db, "evict_del").await, vec!["kept"]);
}

/// A batch insert into an evicted collection loads it back first too.
#[tokio::test]
async fn batch_insert_into_an_evicted_collection_keeps_its_vectors() {
    let db = open_db_with_budget(100 * 1024 * 1024).await;
    db.batch_vector_insert("evict_batch", &[("old", &[1.0_f32, 0.0, 0.0][..])])
        .await
        .unwrap();
    assert_eq!(db.evict_collections(1).await.unwrap(), 1);

    db.batch_vector_insert("evict_batch", &[("new", &[0.0_f32, 1.0, 0.0][..])])
        .await
        .unwrap();

    assert_eq!(all_ids(&db, "evict_batch").await, vec!["new", "old"]);
}
