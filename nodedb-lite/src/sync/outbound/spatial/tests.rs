use super::*;
use crate::storage::pagedb_storage::PagedbStorageMem;

fn point_geometry() -> nodedb_types::geometry::SridGeometry {
    nodedb_types::geometry::SridGeometry::wgs84(nodedb_types::geometry::Geometry::point(1.0, 2.0))
}

async fn make_queue() -> SpatialOutbound<PagedbStorageMem> {
    let storage = Arc::new(PagedbStorageMem::open_in_memory().await.unwrap());
    SpatialOutbound::open(storage).await.unwrap()
}

#[tokio::test]
async fn stage_and_flush_inserts() {
    let q = make_queue().await;
    q.stage_insert("places", "loc", "doc1", &point_geometry());
    q.stage_insert("places", "loc", "doc2", &point_geometry());

    assert_eq!(q.pending_insert_count().await.unwrap(), 0);

    q.flush_staging().await.unwrap();

    let pairs = q.drain_inserts(usize::MAX).await.unwrap();
    assert_eq!(pairs.len(), 2);
    assert_eq!(pairs[0].1.doc_id, "doc1");
    assert_eq!(pairs[1].1.doc_id, "doc2");
}

#[tokio::test]
async fn stage_and_flush_deletes() {
    let q = make_queue().await;
    q.stage_delete("places", "loc", "doc1");

    q.flush_staging().await.unwrap();

    let pairs = q.drain_deletes(usize::MAX).await.unwrap();
    assert_eq!(pairs.len(), 1);
    assert_eq!(pairs[0].1.doc_id, "doc1");
}

#[tokio::test]
async fn ack_insert_keys_removes_entries() {
    let q = make_queue().await;
    q.stage_insert("places", "loc", "doc1", &point_geometry());
    q.stage_insert("places", "loc", "doc2", &point_geometry());
    q.flush_staging().await.unwrap();

    let pairs = q.drain_inserts(1).await.unwrap();
    assert_eq!(pairs.len(), 1);
    let keys: Vec<Vec<u8>> = pairs.into_iter().map(|(k, _)| k).collect();
    q.ack_insert_keys(&keys).await.unwrap();

    assert_eq!(q.pending_insert_count().await.unwrap(), 1);
}

#[tokio::test]
async fn ack_delete_keys_removes_entries() {
    let q = make_queue().await;
    q.stage_delete("places", "loc", "doc1");
    q.stage_delete("places", "loc", "doc2");
    q.flush_staging().await.unwrap();

    let pairs = q.drain_deletes(1).await.unwrap();
    assert_eq!(pairs.len(), 1);
    let keys: Vec<Vec<u8>> = pairs.into_iter().map(|(k, _)| k).collect();
    q.ack_delete_keys(&keys).await.unwrap();

    assert_eq!(q.pending_delete_count().await.unwrap(), 1);
}

#[tokio::test]
async fn geometry_bytes_round_trip() {
    let geom = point_geometry();
    let q = make_queue().await;
    q.stage_insert("places", "loc", "doc1", &geom);
    q.flush_staging().await.unwrap();
    let pairs = q.drain_inserts(usize::MAX).await.unwrap();
    assert!(!pairs[0].1.geometry_bytes.is_empty());
    let restored: nodedb_types::geometry::SridGeometry =
        zerompk::from_msgpack(&pairs[0].1.geometry_bytes).expect("geometry round-trip deserialise");
    assert_eq!(geom, restored);
}

/// A projected geometry with Z and M crosses the queue as
/// `[srid, geometry, z, m]` and decodes to the same SRID and ordinates.
#[tokio::test]
async fn srid_and_ordinates_survive_the_queue() {
    use nodedb_types::geometry::{Geometry, Ordinates, Srid, SridGeometry};
    let geom = SridGeometry::with_ordinates(
        Srid::new(32650).unwrap(),
        Geometry::line_string(vec![[500_000.0, 4_000_000.0], [500_010.0, 4_000_020.0]]),
        Ordinates::new(Some(vec![12.5, 13.0]), Some(vec![1.0, 2.0])),
    )
    .unwrap();
    let q = make_queue().await;
    q.stage_insert("sites", "path", "doc1", &geom);
    q.flush_staging().await.unwrap();
    let pairs = q.drain_inserts(usize::MAX).await.unwrap();
    let bytes = &pairs[0].1.geometry_bytes;

    let msg = nodedb_types::sync::wire::SpatialInsertMsg {
        lite_id: "lite-1".into(),
        collection: "sites".into(),
        field: "path".into(),
        doc_id: "doc1".into(),
        geometry_bytes: bytes.clone(),
        batch_id: pairs[0].1.batch_id,
        producer_id: 1,
        epoch: 1,
        seq: 1,
    };
    let wire = zerompk::to_msgpack_vec(&msg).unwrap();
    let back: nodedb_types::sync::wire::SpatialInsertMsg = zerompk::from_msgpack(&wire).unwrap();
    let restored: SridGeometry = zerompk::from_msgpack(&back.geometry_bytes).unwrap();
    assert_eq!(restored, geom);
    assert_eq!(restored.srid.code(), 32650);
    assert_eq!(restored.ordinates().z(), Some(&[12.5, 13.0][..]));
    assert_eq!(restored.ordinates().m(), Some(&[1.0, 2.0][..]));
}

#[tokio::test]
async fn durable_cap_returns_backpressure() {
    let storage = Arc::new(PagedbStorageMem::open_in_memory().await.unwrap());
    let q = SpatialOutbound::open_with_cap(storage, 2).await.unwrap();
    q.stage_insert("places", "loc", "a", &point_geometry());
    q.stage_insert("places", "loc", "b", &point_geometry());
    q.stage_insert("places", "loc", "c", &point_geometry());
    let err = q.flush_staging().await.unwrap_err();
    assert!(matches!(err, LiteError::Backpressure { .. }));
    assert_eq!(q.staging_inserts.len(), 1);
}

#[tokio::test]
async fn survives_reload() {
    let storage = Arc::new(PagedbStorageMem::open_in_memory().await.unwrap());
    {
        let q = SpatialOutbound::open(Arc::clone(&storage)).await.unwrap();
        q.stage_insert("places", "loc", "v1", &point_geometry());
        q.flush_staging().await.unwrap();
    }
    let q = SpatialOutbound::open(Arc::clone(&storage)).await.unwrap();
    assert_eq!(q.pending_insert_count().await.unwrap(), 1);
    q.stage_insert("places", "loc", "v2", &point_geometry());
    q.flush_staging().await.unwrap();
    assert_eq!(q.pending_insert_count().await.unwrap(), 2);
}
