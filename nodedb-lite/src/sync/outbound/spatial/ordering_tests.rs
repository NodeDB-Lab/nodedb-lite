// SPDX-License-Identifier: Apache-2.0

//! Spatial inserts and deletes share one ID order across both queues.

use super::*;
use crate::engine::spatial::prepared::SpatialStep;
use crate::storage::pagedb_storage::PagedbStorageMem;

fn point() -> nodedb_types::geometry::SridGeometry {
    nodedb_types::geometry::SridGeometry::wgs84(nodedb_types::geometry::Geometry::point(1.0, 2.0))
}

fn shape(operations: &[PendingSpatialOperation]) -> Vec<(bool, String)> {
    operations
        .iter()
        .map(|operation| match operation {
            PendingSpatialOperation::Insert { entry, .. } => (true, entry.doc_id.clone()),
            PendingSpatialOperation::Delete { entry, .. } => (false, entry.doc_id.clone()),
        })
        .collect()
}

#[tokio::test]
async fn steps_and_staged_entries_keep_one_order_across_both_queues() {
    let storage = Arc::new(PagedbStorageMem::open_in_memory().await.unwrap());
    let queue = SpatialOutbound::open(Arc::clone(&storage)).await.unwrap();
    let steps = [
        SpatialStep::put("p", "loc", "a", point()),
        SpatialStep::remove("p", "loc", "a"),
        SpatialStep::put("p", "loc", "b", point()),
    ];
    for batch in queue.prepare_steps(&steps).await.unwrap() {
        batch.execute().await.unwrap();
    }
    queue.stage_delete("p", "loc", "b");
    queue.flush_staging().await.unwrap();
    let merged = merge_operations(
        queue.drain_inserts(usize::MAX).await.unwrap(),
        queue.drain_deletes(usize::MAX).await.unwrap(),
        usize::MAX,
    );
    assert_eq!(
        shape(&merged),
        vec![
            (true, "a".to_owned()),
            (false, "a".to_owned()),
            (true, "b".to_owned()),
            (false, "b".to_owned()),
        ]
    );

    // The order survives a reopen of the queues.
    drop(queue);
    let reopened = SpatialOutbound::open(storage).await.unwrap();
    for batch in reopened
        .prepare_steps(&[SpatialStep::put("p", "loc", "c", point())])
        .await
        .unwrap()
    {
        batch.execute().await.unwrap();
    }
    let merged = merge_operations(
        reopened.drain_inserts(usize::MAX).await.unwrap(),
        reopened.drain_deletes(usize::MAX).await.unwrap(),
        2,
    );
    assert_eq!(
        shape(&merged),
        vec![(true, "a".to_owned()), (false, "a".to_owned())],
        "a limit keeps a gapless prefix of the shared order"
    );
    let all = merge_operations(
        reopened.drain_inserts(usize::MAX).await.unwrap(),
        reopened.drain_deletes(usize::MAX).await.unwrap(),
        usize::MAX,
    );
    assert_eq!(
        all.last().map(|op| shape(std::slice::from_ref(op))),
        Some(vec![(true, "c".to_owned())])
    );
}
