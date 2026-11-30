// SPDX-License-Identifier: Apache-2.0
//! Ordered SQL KV preparation. Source commits prepare their own outbound records.
use crate::engine::fts::coordinator::TextMutationPermit;
use crate::error::LiteError;
use crate::query::engine::LiteQueryEngine;
use crate::storage::engine::StorageEngine;
use nodedb_types::result::QueryResult;
use std::future::Future;
pub(crate) type KvTouched = (String, Vec<u8>);

pub(crate) async fn record_kv_write<S, F>(
    engine: &LiteQueryEngine<S>,
    _touched: Vec<KvTouched>,
    write: F,
) -> Result<QueryResult, LiteError>
where
    S: StorageEngine,
    F: Future<Output = Result<QueryResult, LiteError>>,
{
    super::source::ordered(engine, write).await
}

/// Truncate `collection` under `permit`. With no permit the truncate
/// waits for write admission.
pub(crate) async fn truncate_recorded<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    permit: Option<&TextMutationPermit>,
    collection: &str,
) -> Result<QueryResult, LiteError> {
    super::writes::kv_truncate_under(engine, permit, collection).await
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use nodedb_physical::physical_plan::KvCounterShape;
    use nodedb_types::value::Value;

    use super::*;
    use crate::PagedbStorageMem;
    use crate::nodedb::LockExt;
    use crate::query::engine::test_engine;
    use crate::query::kv_ops::reads::kv_key;
    use crate::query::kv_ops::writes::{kv_delete, kv_incr, kv_insert_if_absent, kv_put};
    use crate::storage::engine::WriteOp;
    use crate::sync::{KvOutbound, PendingKvOp, PendingKvWrite};
    use nodedb_types::Namespace;

    async fn synced_engine(cap: usize) -> LiteQueryEngine<PagedbStorageMem> {
        let mut engine = test_engine().await;
        let queue = KvOutbound::open_with_cap(Arc::clone(&engine.storage), cap)
            .await
            .expect("open kv outbound");
        engine.set_kv_outbound(Arc::new(queue));
        engine
    }

    async fn queued(engine: &LiteQueryEngine<PagedbStorageMem>) -> Vec<PendingKvWrite> {
        let queue = engine.kv_outbound.as_ref().expect("queue");
        queue
            .drain(usize::MAX)
            .await
            .expect("drain")
            .into_iter()
            .map(|(_, write)| write)
            .collect()
    }

    fn column(write: &PendingKvWrite, name: &str) -> Option<Value> {
        match &write.op {
            PendingKvOp::Put { row, .. } => match nodedb_types::decode_object(row) {
                Ok(Value::Object(map)) => map.get(name).cloned(),
                other => panic!("queued row is not a map: {other:?}"),
            },
            PendingKvOp::Delete => None,
        }
    }

    fn touched(key: &[u8]) -> Vec<KvTouched> {
        vec![("kv".to_string(), key.to_vec())]
    }

    #[tokio::test]
    async fn a_sql_put_queues_its_row() {
        let engine = synced_engine(16).await;
        record_kv_write(
            &engine,
            touched(b"k1"),
            kv_put(&engine, "kv", b"k1", b"v1", 0),
        )
        .await
        .expect("put");

        let writes = queued(&engine).await;
        assert_eq!(writes.len(), 1);
        assert_eq!(writes[0].key, b"k1".to_vec());
        assert_eq!(
            column(&writes[0], "value"),
            Some(Value::String("v1".into()))
        );
    }

    #[tokio::test]
    async fn a_write_that_changes_nothing_queues_nothing() {
        let engine = synced_engine(16).await;
        kv_put(&engine, "kv", b"k1", b"v1", 0).await.expect("seed");
        let before = queued(&engine).await;
        let result = record_kv_write(
            &engine,
            touched(b"k1"),
            kv_insert_if_absent(&engine, "kv", b"k1", b"v2", 0),
        )
        .await
        .expect("insert if absent");
        assert_eq!(result.rows_affected, 0);
        assert_eq!(queued(&engine).await, before);
    }

    #[tokio::test]
    async fn a_counter_queues_the_value_it_left() {
        let engine = synced_engine(16).await;
        for _ in 0..2 {
            record_kv_write(
                &engine,
                touched(b"n"),
                kv_incr(&engine, "kv", b"n", 3, 0, &KvCounterShape::Raw),
            )
            .await
            .expect("incr");
        }
        let writes = queued(&engine).await;
        assert_eq!(writes.len(), 2);
        assert_eq!(column(&writes[1], "value"), Some(Value::String("6".into())));
    }

    #[tokio::test]
    async fn a_sql_delete_queues_a_delete() {
        let engine = synced_engine(16).await;
        kv_put(&engine, "kv", b"k1", b"v1", 0).await.expect("seed");
        let before = queued(&engine).await.len();
        let keys = vec![b"k1".to_vec()];
        record_kv_write(&engine, touched(b"k1"), kv_delete(&engine, "kv", &keys))
            .await
            .expect("delete");
        let writes = queued(&engine).await;
        assert_eq!(writes.len(), before + 1);
        assert_eq!(writes[before].op, PendingKvOp::Delete);
    }

    #[tokio::test]
    async fn a_full_queue_refuses_the_write_before_it_applies() {
        let engine = synced_engine(1).await;
        record_kv_write(&engine, touched(b"a"), kv_put(&engine, "kv", b"a", b"1", 0))
            .await
            .expect("first put");
        let refused =
            record_kv_write(&engine, touched(b"b"), kv_put(&engine, "kv", b"b", b"2", 0)).await;
        assert!(matches!(refused, Err(LiteError::Backpressure { .. })));
        let stored = engine
            .storage
            .get(Namespace::Kv, &kv_key("kv", b"b"))
            .await
            .expect("get");
        assert_eq!(stored, None, "the refused write left no local row");
    }

    #[tokio::test]
    async fn truncate_queues_a_delete_for_stored_and_buffered_keys() {
        // `b` sits in the public API's write buffer, not in storage yet.
        let engine = synced_engine(16).await;
        kv_put(&engine, "kv", b"a", b"1", 0).await.expect("seed");
        kv_put(&engine, "other", b"z", b"9", 0).await.expect("seed");
        {
            let mut buf = engine.kv_local.write_buf.lock_or_recover();
            let rkey = kv_key("kv", b"b");
            Arc::make_mut(&mut buf.overlay).insert(rkey.clone(), Some(vec![0; 8]));
            buf.ops.push(WriteOp::Put {
                ns: Namespace::Kv,
                key: rkey,
                value: vec![0; 8],
            });
        }

        let before = queued(&engine).await.len();
        truncate_recorded(&engine, None, "kv")
            .await
            .expect("truncate");

        let writes = queued(&engine).await;
        let deleted: Vec<Vec<u8>> = writes[before..]
            .iter()
            .map(|w| {
                assert_eq!(w.collection, "kv");
                assert_eq!(w.op, PendingKvOp::Delete);
                w.key.clone()
            })
            .collect();
        assert_eq!(deleted, vec![b"a".to_vec(), b"b".to_vec()]);
    }
}
