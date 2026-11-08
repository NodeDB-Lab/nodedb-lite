// SPDX-License-Identifier: Apache-2.0

//! Atomic preparation, cancellation, and live transport coverage.

use super::{
    FtsOutbound, FtsPreparedBatch, PendingFtsIndex, PreparedFtsEntries,
    injected::{InterruptedStorage, Interruption, PutRule},
};
use crate::{error::LiteError, nodedb::lock_ext::LockExt, storage::engine::StorageEngine};
use nodedb_types::Namespace;
use std::sync::Arc;

fn entries(id: &str) -> Vec<(String, Vec<(String, String)>)> {
    vec![(id.into(), vec![("body".into(), id.into())])]
}

#[tokio::test]
async fn preparation_stays_invisible_until_publication() {
    fn owned_send<T: Send + 'static>() {}
    owned_send::<PreparedFtsEntries<InterruptedStorage>>();
    let storage = Arc::new(InterruptedStorage::new().await);
    let queue = FtsOutbound::open(Arc::clone(&storage)).await.unwrap();
    let prepared = queue
        .prepare_document_entries("docs", &entries("new"))
        .await
        .unwrap();
    assert_eq!(queue.pending_index_count().await.unwrap(), 0);
    assert!(queue.drain_indexes(10).await.unwrap().is_empty());
    let mut prepared = FtsPreparedBatch::bind(vec![prepared])
        .await
        .unwrap()
        .unwrap();
    let writes = prepared.take_writes();
    prepared.before_io();
    storage.batch_write(&writes).await.unwrap();
    assert!(queue.drain_indexes(10).await.unwrap().is_empty());
    prepared.publish();
    let rows = queue.drain_indexes(10).await.unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].1.doc_id, "new");
}

#[tokio::test]
async fn discarded_preparation_releases_capacity_and_preserves_staging() {
    let storage = Arc::new(InterruptedStorage::new().await);
    let queue = FtsOutbound::open_with_cap(Arc::clone(&storage), 2)
        .await
        .unwrap();
    queue
        .stage_index("docs", "staged", entries("staged").remove(0).1)
        .unwrap();
    let prepared = queue
        .prepare_document_entries("docs", &entries("discarded"))
        .await
        .unwrap();
    drop(prepared);
    assert_eq!(queue.pending_index_count().await.unwrap(), 0);
    assert_eq!(queue.shared.state.lock_or_recover().staged.len(), 1);
    let prepared = queue
        .prepare_document_entries("docs", &entries("kept"))
        .await
        .unwrap();
    let mut prepared = FtsPreparedBatch::bind(vec![prepared])
        .await
        .unwrap()
        .unwrap();
    let writes = prepared.take_writes();
    prepared.before_io();
    storage.batch_write(&writes).await.unwrap();
    prepared.publish();
    let rows = queue.drain_indexes(10).await.unwrap();
    assert_eq!(
        rows.iter()
            .map(|(_, entry)| entry.doc_id.as_str())
            .collect::<Vec<_>>(),
        vec!["staged", "kept"]
    );
}

#[tokio::test]
async fn capacity_rejection_preserves_queue_and_releases_spill_ownership() {
    let storage = Arc::new(InterruptedStorage::new().await);
    let queue = FtsOutbound::open_with_cap(Arc::clone(&storage), 1)
        .await
        .unwrap();
    queue
        .stage_index("docs", "old", entries("old").remove(0).1)
        .unwrap();
    queue.flush_staging().await.unwrap();
    assert!(matches!(
        queue
            .prepare_document_entries("docs", &entries("new"))
            .await,
        Err(LiteError::Backpressure { .. })
    ));
    let rows = queue.drain_indexes(10).await.unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].1.doc_id, "old");
    queue.ack_index_keys(&[rows[0].0.clone()]).await.unwrap();
    let prepared = queue
        .prepare_document_entries("docs", &entries("later"))
        .await
        .unwrap();
    drop(prepared);
}

#[tokio::test]
async fn existing_ack_and_seq_updates_survive_publication_and_reopen() {
    let storage = Arc::new(InterruptedStorage::new().await);
    let queue = FtsOutbound::open(Arc::clone(&storage)).await.unwrap();
    for id in ["acked", "resequence"] {
        queue
            .stage_index("docs", id, entries(id).remove(0).1)
            .unwrap();
    }
    queue.flush_staging().await.unwrap();
    let old = queue.drain_indexes(10).await.unwrap();
    let prepared = queue
        .prepare_document_entries("docs", &entries("new"))
        .await
        .unwrap();
    queue.ack_index_keys(&[old[0].0.clone()]).await.unwrap();
    let mut sequenced = old[1].1.clone();
    sequenced.seq = 91;
    let tracker = crate::sync::stream_seq::StreamSeqTracker::load(Arc::clone(&storage))
        .await
        .unwrap();
    tracker
        .record_ack(
            nodedb_types::sync::wire::stream_id_for(
                nodedb_types::sync::wire::EngineKind::Fts,
                "docs",
            ),
            91,
        )
        .await
        .unwrap();
    queue
        .update_index_entry(&old[1].0, &sequenced)
        .await
        .unwrap();
    queue
        .mark_index_in_flight(sequenced.batch_id, old[1].0.clone())
        .await;
    let mut prepared = FtsPreparedBatch::bind(vec![prepared])
        .await
        .unwrap()
        .unwrap();
    let writes = prepared.take_writes();
    prepared.before_io();
    storage.batch_write(&writes).await.unwrap();
    prepared.publish();
    let rows = queue.drain_indexes(10).await.unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].1.doc_id, "new");
    let reopened = FtsOutbound::open(Arc::clone(&storage)).await.unwrap();
    let rows = reopened.drain_indexes(10).await.unwrap();
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0].1.doc_id, "resequence");
    assert_eq!(rows[0].1.seq, 91);
    assert_eq!(rows[1].1.doc_id, "new");
}

#[tokio::test]
async fn captured_persisted_staging_never_resurrects_after_ack() {
    let storage = Arc::new(InterruptedStorage::new().await);
    let queue = FtsOutbound::open(Arc::clone(&storage)).await.unwrap();
    queue
        .stage_index("docs", "old", entries("old").remove(0).1)
        .unwrap();
    *storage.rule.lock_or_recover() = Some(PutRule {
        namespace: Namespace::FtsIndexPending,
        skip: 0,
        interruption: Interruption::ErrorAfter,
    });
    queue.flush_staging().await.unwrap();
    assert!(queue.shared.state.lock_or_recover().staged.is_empty());
    let key = queue.drain_indexes(10).await.unwrap()[0].0.clone();
    let prepared = queue
        .prepare_document_entries("docs", &entries("new"))
        .await
        .unwrap();
    queue.ack_index_keys(&[key]).await.unwrap();
    let mut prepared = FtsPreparedBatch::bind(vec![prepared])
        .await
        .unwrap()
        .unwrap();
    let writes = prepared.take_writes();
    assert_eq!(writes.len(), 2);
    prepared.before_io();
    storage.batch_write(&writes).await.unwrap();
    prepared.publish();
    let reopened = FtsOutbound::open(Arc::clone(&storage)).await.unwrap();
    let rows = reopened.drain_indexes(10).await.unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].1.doc_id, "new");
}

#[tokio::test]
async fn publication_performs_no_storage_put_and_preserves_later_staging() {
    let storage = Arc::new(InterruptedStorage::new().await);
    let queue = FtsOutbound::open(Arc::clone(&storage)).await.unwrap();
    let prepared = queue
        .prepare_document_entries("docs", &entries("first"))
        .await
        .unwrap();
    queue
        .stage_index("docs", "later", entries("later").remove(0).1)
        .unwrap();
    let mut prepared = FtsPreparedBatch::bind(vec![prepared])
        .await
        .unwrap()
        .unwrap();
    let writes = prepared.take_writes();
    prepared.before_io();
    storage.batch_write(&writes).await.unwrap();
    *storage.rule.lock_or_recover() = Some(PutRule {
        namespace: Namespace::FtsIndexPending,
        skip: 0,
        interruption: Interruption::ErrorBefore,
    });
    prepared.publish();
    assert!(storage.rule.lock_or_recover().is_some());
    assert!(queue.flush_staging().await.is_err());
    let rows = queue.drain_indexes(10).await.unwrap();
    assert_eq!(
        rows.iter()
            .map(|(_, entry)| entry.doc_id.as_str())
            .collect::<Vec<_>>(),
        vec!["first", "later"]
    );
}

#[tokio::test]
async fn committed_batch_recovers_indexes_and_deletes_without_publication() {
    let storage = Arc::new(InterruptedStorage::new().await);
    let queue = FtsOutbound::open(Arc::clone(&storage)).await.unwrap();
    let mut changes = entries("indexed");
    changes.push(("deleted".into(), Vec::new()));
    let prepared = queue
        .prepare_document_entries("docs", &changes)
        .await
        .unwrap();
    let mut prepared = FtsPreparedBatch::bind(vec![prepared])
        .await
        .unwrap()
        .unwrap();
    let writes = prepared.take_writes();
    prepared.before_io();
    storage.batch_write(&writes).await.unwrap();
    queue.seal();
    prepared.abandon();
    drop(queue);
    let reopened = FtsOutbound::open(Arc::clone(&storage)).await.unwrap();
    assert_eq!(
        reopened.drain_indexes(10).await.unwrap()[0].1.doc_id,
        "indexed"
    );
    assert_eq!(
        reopened.drain_deletes(10).await.unwrap()[0].1.doc_id,
        "deleted"
    );
    let bytes = storage
        .scan_prefix(Namespace::FtsIndexPending, &[])
        .await
        .unwrap();
    let entry: PendingFtsIndex = zerompk::from_msgpack(&bytes[0].1).unwrap();
    assert_eq!(entry.seq, 0);
}

#[tokio::test]
async fn recovered_and_new_entries_keep_distinct_index_and_delete_ack_keys() {
    let storage = Arc::new(InterruptedStorage::new().await);
    let queue = FtsOutbound::open(Arc::clone(&storage)).await.unwrap();
    let mut changes = entries("old-index");
    changes.push(("old-delete".into(), Vec::new()));
    let prepared = queue
        .prepare_document_entries("docs", &changes)
        .await
        .unwrap();
    let mut prepared = FtsPreparedBatch::bind(vec![prepared])
        .await
        .unwrap()
        .unwrap();
    let writes = prepared.take_writes();
    prepared.before_io();
    storage.batch_write(&writes).await.unwrap();
    prepared.publish();
    drop(queue);

    let queue = FtsOutbound::open(Arc::clone(&storage)).await.unwrap();
    let mut changes = entries("new-index");
    changes.push(("new-delete".into(), Vec::new()));
    let prepared = queue
        .prepare_document_entries("docs", &changes)
        .await
        .unwrap();
    let mut prepared = FtsPreparedBatch::bind(vec![prepared])
        .await
        .unwrap()
        .unwrap();
    let writes = prepared.take_writes();
    prepared.before_io();
    storage.batch_write(&writes).await.unwrap();
    prepared.publish();
    let indexes = queue.drain_indexes(10).await.unwrap();
    let deletes = queue.drain_deletes(10).await.unwrap();
    assert_eq!(indexes.len(), 2);
    assert_eq!(deletes.len(), 2);
    assert!(indexes[1].1.batch_id > deletes[0].1.batch_id);
    assert!(deletes[1].1.batch_id > indexes[1].1.batch_id);
    for (key, entry) in &indexes {
        queue
            .mark_index_in_flight(entry.batch_id, key.clone())
            .await;
    }
    for (key, entry) in &deletes {
        queue
            .mark_delete_in_flight(entry.batch_id, key.clone())
            .await;
    }
    let old_index_key = queue
        .ack_index_in_flight(indexes[0].1.batch_id)
        .await
        .unwrap();
    let old_delete_key = queue
        .ack_delete_in_flight(deletes[0].1.batch_id)
        .await
        .unwrap();
    assert_eq!(old_index_key, indexes[0].0);
    assert_eq!(old_delete_key, deletes[0].0);
    queue.ack_index_keys(&[old_index_key]).await.unwrap();
    queue.ack_delete_keys(&[old_delete_key]).await.unwrap();

    let reopened = FtsOutbound::open(Arc::clone(&storage)).await.unwrap();
    assert_eq!(reopened.drain_indexes(10).await.unwrap()[0].0, indexes[1].0);
    assert_eq!(reopened.drain_deletes(10).await.unwrap()[0].0, deletes[1].0);
    let new_index_key = queue
        .ack_index_in_flight(indexes[1].1.batch_id)
        .await
        .unwrap();
    let new_delete_key = queue
        .ack_delete_in_flight(deletes[1].1.batch_id)
        .await
        .unwrap();
    assert_eq!(new_index_key, indexes[1].0);
    assert_eq!(new_delete_key, deletes[1].0);
    queue.ack_index_keys(&[new_index_key]).await.unwrap();
    queue.ack_delete_keys(&[new_delete_key]).await.unwrap();
    let reopened = FtsOutbound::open(storage).await.unwrap();
    assert_eq!(reopened.pending_index_count().await.unwrap(), 0);
    assert_eq!(reopened.pending_delete_count().await.unwrap(), 0);
}

#[tokio::test]
async fn recovery_reads_every_page_and_excludes_counter_exhaustion() {
    use crate::storage::engine::WriteOp;
    let storage = Arc::new(InterruptedStorage::new().await);
    let mut writes = Vec::new();
    for id in 1..=257u64 {
        let entry = super::PendingFtsDelete {
            batch_id: if id == 257 { 900 } else { id },
            collection: "docs".into(),
            doc_id: id.to_string(),
            seq: 0,
        };
        writes.push(WriteOp::Put {
            ns: Namespace::FtsDeletePending,
            key: id.to_be_bytes().to_vec(),
            value: zerompk::to_msgpack_vec(&entry).unwrap(),
        });
    }
    storage.batch_write(&writes).await.unwrap();
    let queue = FtsOutbound::open(Arc::clone(&storage)).await.unwrap();
    let prepared = queue
        .prepare_document_entries("docs", &entries("new"))
        .await
        .unwrap();
    let mut prepared = FtsPreparedBatch::bind(vec![prepared])
        .await
        .unwrap()
        .unwrap();
    let writes = prepared.take_writes();
    prepared.before_io();
    storage.batch_write(&writes).await.unwrap();
    prepared.publish();
    assert_eq!(
        queue.drain_indexes(usize::MAX).await.unwrap()[0].1.batch_id,
        901
    );
    drop(queue);
    let entry = super::PendingFtsDelete {
        batch_id: u64::MAX,
        collection: "docs".into(),
        doc_id: "exhausted".into(),
        seq: 0,
    };
    storage
        .put(
            Namespace::FtsDeletePending,
            &258u64.to_be_bytes(),
            &zerompk::to_msgpack_vec(&entry).unwrap(),
        )
        .await
        .unwrap();
    storage
        .put(
            Namespace::Meta,
            super::recovery::HIGH_WATER_KEY,
            &u64::MAX.to_be_bytes(),
        )
        .await
        .unwrap();
    assert!(matches!(
        FtsOutbound::open(storage).await,
        Err(LiteError::Backpressure { .. })
    ));
}
