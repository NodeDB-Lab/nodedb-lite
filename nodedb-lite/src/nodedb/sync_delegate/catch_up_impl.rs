// SPDX-License-Identifier: Apache-2.0

//! `SyncCatchUpDelegate` for `NodeDbLite`, and the persisted shape set.
//!
//! Each shape lives in the `Meta` namespace under `sync.shape:<shape_id>`:
//! its MessagePack `ShapeDefinition`.

use nodedb_types::Namespace;
use nodedb_types::error::{NodeDbError, NodeDbResult};
use nodedb_types::sync::shape::ShapeDefinition;
use nodedb_types::sync::wire::CollectionPurgedMsg;

use crate::nodedb::core::NodeDbLite;
use crate::storage::engine::{StorageEngine, WriteOp};

/// Key prefix of a persisted shape in the `Meta` namespace.
const SHAPE_PREFIX: &[u8] = b"sync.shape:";

fn shape_key(shape_id: &str) -> Vec<u8> {
    let mut key = SHAPE_PREFIX.to_vec();
    key.extend_from_slice(shape_id.as_bytes());
    key
}

/// Every persisted shape. One that does not decode is skipped with a
/// warning: the next persist of the shape set replaces it.
async fn load_shapes_impl<S: StorageEngine>(db: &NodeDbLite<S>) -> Vec<ShapeDefinition> {
    let pairs = match db.storage.scan_prefix(Namespace::Meta, SHAPE_PREFIX).await {
        Ok(pairs) => pairs,
        Err(error) => {
            tracing::warn!(%error, "SyncDelegate: persisted shapes read failed");
            return Vec::new();
        }
    };
    pairs
        .into_iter()
        .filter_map(
            |(key, value)| match zerompk::from_msgpack::<ShapeDefinition>(&value) {
                Ok(shape) => Some(shape),
                Err(error) => {
                    tracing::warn!(
                        key = %String::from_utf8_lossy(&key),
                        %error,
                        "SyncDelegate: skipping a persisted shape that does not decode"
                    );
                    None
                }
            },
        )
        .collect()
}

/// Persist or update a single shape definition in `Namespace::Meta`.
#[cfg(feature = "sync")]
pub(in crate::nodedb) async fn persist_one_shape<S: StorageEngine>(
    db: &NodeDbLite<S>,
    shape: &ShapeDefinition,
) -> NodeDbResult<()> {
    let value = zerompk::to_msgpack_vec(shape).map_err(|e| {
        NodeDbError::serialization("msgpack", format!("shape '{}' encode: {e}", shape.shape_id))
    })?;
    db.storage
        .put(Namespace::Meta, &shape_key(&shape.shape_id), &value)
        .await?;
    Ok(())
}

/// Remove a single persisted shape definition from `Namespace::Meta`.
/// Returns `true` if a persisted entry existed.
#[cfg(feature = "sync")]
pub(in crate::nodedb) async fn delete_one_shape<S: StorageEngine>(
    db: &NodeDbLite<S>,
    shape_id: &str,
) -> NodeDbResult<bool> {
    let key = shape_key(shape_id);
    let existed = db.storage.get(Namespace::Meta, &key).await?.is_some();
    if existed {
        db.storage.delete(Namespace::Meta, &key).await?;
    }
    Ok(existed)
}

/// Replace the persisted shape set with `shapes` in one storage batch.
async fn persist_shapes_impl<S: StorageEngine>(
    db: &NodeDbLite<S>,
    shapes: &[ShapeDefinition],
) -> NodeDbResult<()> {
    let mut ops: Vec<WriteOp> = db
        .storage
        .scan_prefix(Namespace::Meta, SHAPE_PREFIX)
        .await?
        .into_iter()
        .map(|(key, _)| WriteOp::Delete {
            ns: Namespace::Meta,
            key,
        })
        .collect();
    for shape in shapes {
        let value = zerompk::to_msgpack_vec(shape).map_err(|e| {
            NodeDbError::serialization("msgpack", format!("shape '{}' encode: {e}", shape.shape_id))
        })?;
        ops.push(WriteOp::Put {
            ns: Namespace::Meta,
            key: shape_key(&shape.shape_id),
            value,
        });
    }
    // No stored shape and none to store: the set is already persisted.
    if !ops.is_empty() {
        db.storage.batch_write(&ops).await?;
    }
    Ok(())
}

#[async_trait::async_trait]
impl<S: StorageEngine> crate::sync::SyncCatchUpDelegate for NodeDbLite<S> {
    async fn purge_collection(&self, purge: &CollectionPurgedMsg) -> Result<(), NodeDbError> {
        NodeDbLite::apply_collection_purged(self, purge).await
    }

    async fn drop_collection_local_state(&self, collection: &str) -> Result<(), NodeDbError> {
        NodeDbLite::drop_collection_local_state(self, collection).await
    }

    async fn load_server_watermark(&self) -> u64 {
        super::purge::load_server_watermark_impl(self).await
    }

    async fn persist_server_watermark(&self, watermark: u64) -> Result<(), NodeDbError> {
        super::purge::persist_server_watermark_impl(self, watermark).await
    }

    async fn load_shapes(&self) -> Vec<ShapeDefinition> {
        let _guard = self.shape_lock.lock().await;
        load_shapes_impl(self).await
    }

    async fn persist_shapes(&self, shapes: &[ShapeDefinition]) -> Result<(), NodeDbError> {
        let _guard = self.shape_lock.lock().await;
        persist_shapes_impl(self, shapes).await
    }

    async fn load_shapes_unlocked(&self) -> Vec<ShapeDefinition> {
        load_shapes_impl(self).await
    }

    async fn persist_shapes_unlocked(&self, shapes: &[ShapeDefinition]) -> Result<(), NodeDbError> {
        persist_shapes_impl(self, shapes).await
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use nodedb_types::sync::shape::ShapeType;

    use super::*;
    use crate::sync::SyncCatchUpDelegate;
    use crate::{Encryption, PagedbStorageDefault};

    async fn open(path: &std::path::Path) -> Arc<NodeDbLite<PagedbStorageDefault>> {
        let storage = PagedbStorageDefault::open(path, Encryption::Plaintext)
            .await
            .expect("open storage");
        NodeDbLite::open(storage).await.expect("open db")
    }

    fn shape(id: &str) -> ShapeDefinition {
        ShapeDefinition {
            shape_id: id.into(),
            tenant_id: 1,
            shape_type: ShapeType::Document {
                collection: "orders".into(),
                predicate: Vec::new(),
            },
            description: String::new(),
            field_filter: vec![],
        }
    }

    /// The persisted shape set survives a restart, and a persist replaces it.
    #[tokio::test(flavor = "multi_thread")]
    async fn the_shape_set_is_persisted_and_replaced() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("shapes.pagedb");
        {
            let db = open(&path).await;
            assert!(SyncCatchUpDelegate::load_shapes(&*db).await.is_empty());
            SyncCatchUpDelegate::persist_shapes(&*db, &[shape("a"), shape("b")])
                .await
                .expect("persist");
            SyncCatchUpDelegate::persist_shapes(&*db, &[shape("b")])
                .await
                .expect("replace");
            db.shutdown().await;
        }
        let db = open(&path).await;
        let ids: Vec<String> = SyncCatchUpDelegate::load_shapes(&*db)
            .await
            .into_iter()
            .map(|s| s.shape_id)
            .collect();
        assert_eq!(ids, vec!["b".to_string()]);
        db.shutdown().await;
    }
}
