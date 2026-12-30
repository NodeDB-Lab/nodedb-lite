// SPDX-License-Identifier: Apache-2.0
//! Apply a KV row that Origin pushes to this replica.
//!
//! Origin sends a KV write as the `{key, value…}` row that every KV read
//! returns. The row decodes to the body a local write of the same row
//! stores (`query::kv_ops::body`).
//!
//! The body goes through the KV write buffer, so it orders after every
//! buffered local write. The buffer then flushes, so the row is durable and
//! visible to SQL reads once the apply returns. The write skips the CRDT
//! delta log: the row came from Origin, so pushing it back would echo it.
//! Origin's row carries no TTL, so the entry stores no expiry.

use nodedb_types::Namespace;
use nodedb_types::error::{NodeDbError, NodeDbResult};

use super::super::NodeDbLite;
use super::ddl::CollectionMeta;
use super::kv::{encode_value, kv_key};
use crate::storage::engine::{StorageEngine, WriteOp};

impl<S: StorageEngine> NodeDbLite<S> {
    /// Whether `name` is a KV collection in this replica's catalog.
    ///
    /// A name with no persisted collection meta is not a KV collection.
    pub(crate) async fn is_kv_collection(&self, name: &str) -> NodeDbResult<bool> {
        let key = format!("collection:{name}");
        let Some(bytes) = self.storage.get(Namespace::Meta, key.as_bytes()).await? else {
            return Ok(false);
        };
        let meta: CollectionMeta = sonic_rs::from_slice(&bytes).map_err(|e| {
            NodeDbError::serialization(
                "json",
                format!("collection meta of '{name}' does not decode: {e}"),
            )
        })?;
        Ok(meta.collection_type == "kv")
    }

    /// Store the KV row Origin pushed for `key`, or remove `key` when
    /// `delete` is set.
    ///
    /// A payload that is not a `{key, value…}` row map is a serialization
    /// error, and nothing is stored.
    pub(crate) async fn kv_apply_remote_row(
        &self,
        collection: &str,
        key: &str,
        row: &[u8],
        delete: bool,
    ) -> NodeDbResult<()> {
        let rkey = kv_key(collection, key.as_bytes());
        let entry = if delete {
            None
        } else {
            let body = crate::query::kv_ops::body::kv_body_from_row(key, row).map_err(|e| {
                NodeDbError::serialization(
                    "msgpack",
                    format!("KV row push for '{collection}': {e}"),
                )
            })?;
            Some(encode_value(0, &body))
        };

        self.fts_state
            .commits
            .check_writable("kv remote row")
            .map_err(NodeDbError::from)?;
        let order = crate::query::kv_ops::source::order(&self.kv_local, &self.fts_state.commits)
            .await
            .map_err(NodeDbError::from)?;
        self.kv_flush_ordered(std::sync::Arc::clone(&order)).await?;
        let write = match entry {
            Some(value) => WriteOp::Put {
                ns: Namespace::Kv,
                key: rkey,
                value,
            },
            None => WriteOp::Delete {
                ns: Namespace::Kv,
                key: rkey,
            },
        };
        #[cfg(feature = "sql")]
        {
            let source = crate::query::kv_ops::source::engine_source(&self.query_engine);
            #[cfg(not(target_arch = "wasm32"))]
            let source = {
                let mut source = source;
                source.queue = None;
                source
            };
            source
                .commit(vec![write], order, None, false, 0)
                .await
                .map_err(NodeDbError::from)?;
            Ok(())
        }
        #[cfg(not(feature = "sql"))]
        {
            let _ = (write, order);
            Err(crate::error::LiteError::EngineNotCompiled {
                engine: "sql",
                feature: "sql",
            }
            .into())
        }
    }
}

#[cfg(all(test, feature = "sql"))]
mod tests {
    use nodedb_query::msgpack_scan::kv_row_msgpack;
    use nodedb_types::KvConfig;
    use nodedb_types::columnar::{ColumnDef, ColumnType, StrictSchema};

    use crate::storage::pagedb_storage::PagedbStorageMem;

    use super::*;

    async fn open_db_with_kv(collection: &str) -> std::sync::Arc<NodeDbLite<PagedbStorageMem>> {
        let storage = PagedbStorageMem::open_in_memory()
            .await
            .expect("open in-memory storage");
        let db = NodeDbLite::open(storage).await.expect("open NodeDbLite");
        let schema = StrictSchema::new(vec![
            ColumnDef::required("key", ColumnType::String).with_primary_key(),
            ColumnDef::nullable("value", ColumnType::String),
        ])
        .expect("kv schema");
        let config = KvConfig {
            schema,
            ttl: None,
            capacity_hint: 0,
            inline_threshold: nodedb_types::KV_DEFAULT_INLINE_THRESHOLD,
        };
        db.create_kv_collection(collection, &config)
            .await
            .expect("create kv collection");
        db
    }

    #[tokio::test]
    async fn a_pushed_kv_row_reads_back_as_the_same_value_a_local_write_stores() {
        let db = open_db_with_kv("cfg").await;
        db.kv_put("cfg", "local", b"v1").await.expect("local put");

        let row = kv_row_msgpack("remote", b"v1").expect("row");
        db.apply_remote_row("cfg", "remote", crate::sync::RemoteRow::all_time(&row))
            .await
            .expect("apply row");

        let local = db.kv_get("cfg", "local").await.expect("get local");
        let remote = db.kv_get("cfg", "remote").await.expect("get remote");
        assert_eq!(remote.as_deref(), Some(b"v1".as_slice()));
        assert_eq!(remote, local);
    }

    #[tokio::test]
    async fn a_pushed_kv_row_is_durable_without_a_flush() {
        let db = open_db_with_kv("cfg").await;
        let row = kv_row_msgpack("k", b"v1").expect("row");
        db.apply_remote_row("cfg", "k", crate::sync::RemoteRow::all_time(&row))
            .await
            .expect("apply row");

        let stored = db
            .storage
            .get(Namespace::Kv, &kv_key("cfg", b"k"))
            .await
            .expect("read storage");
        assert_eq!(stored, Some(encode_value(0, b"v1")));
    }

    #[tokio::test]
    async fn a_pushed_kv_delete_removes_the_key() {
        let db = open_db_with_kv("cfg").await;
        db.kv_put("cfg", "k", b"v1").await.expect("local put");

        db.apply_remote_row("cfg", "k", crate::sync::RemoteRow::Delete)
            .await
            .expect("apply delete");

        assert_eq!(db.kv_get("cfg", "k").await.expect("get"), None);
    }

    #[tokio::test]
    async fn a_pushed_kv_payload_that_is_not_a_row_map_is_refused() {
        let db = open_db_with_kv("cfg").await;

        let err = db
            .apply_remote_row("cfg", "k", crate::sync::RemoteRow::all_time(b"v1"))
            .await
            .expect_err("raw bytes are not a row");
        assert!(err.message().contains("KV row push for 'cfg'"), "{err}");
        assert_eq!(db.kv_get("cfg", "k").await.expect("get"), None);
    }

    #[tokio::test]
    async fn a_synced_typed_row_takes_a_local_increment() {
        let db = open_db_with_kv("cfg").await;
        let mut columns = std::collections::HashMap::new();
        columns.insert("n".to_string(), nodedb_types::value::Value::Integer(5));
        columns.insert(
            "label".to_string(),
            nodedb_types::value::Value::String("x".into()),
        );
        let origin_body = nodedb_query::msgpack_scan::row_to_kv_body(
            &nodedb_types::value::Value::Object(columns),
            nodedb_query::msgpack_scan::KvBodyShape::Map,
        )
        .expect("origin body");
        let row = kv_row_msgpack("t", &origin_body).expect("row");
        db.apply_remote_row("cfg", "t", crate::sync::RemoteRow::all_time(&row))
            .await
            .expect("apply row");

        assert_eq!(db.kv_increment("cfg", "t", 2).await.expect("incr"), 7);
        let body = db.kv_get("cfg", "t").await.expect("get").expect("row");
        let row = crate::query::kv_ops::body::decode_kv_map(&body)
            .expect("decode")
            .expect("map body");
        assert_eq!(row.get("n"), Some(&nodedb_types::value::Value::Integer(7)));
        assert_eq!(
            row.get("label"),
            Some(&nodedb_types::value::Value::String("x".into()))
        );
    }

    #[tokio::test]
    async fn a_pushed_row_for_a_kv_collection_stays_out_of_the_crdt_log() {
        let db = open_db_with_kv("cfg").await;
        let row = kv_row_msgpack("k", b"v1").expect("row");
        db.apply_remote_row("cfg", "k", crate::sync::RemoteRow::all_time(&row))
            .await
            .expect("apply row");

        assert!(db.pending_crdt_deltas().expect("pending").is_empty());
    }
}
