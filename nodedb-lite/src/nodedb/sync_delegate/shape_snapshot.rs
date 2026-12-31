// SPDX-License-Identifier: Apache-2.0
//! Apply a complete Origin shape snapshot or collection resync to this
//! replica.
//!
//! The snapshot replaces the rows its scope speaks for (see
//! `crate::sync::shape_snapshot`). Each snapshot row goes through the
//! row-push path, so it lands exactly as a pushed post-image does. A local
//! row the scope covers that the snapshot lacks then goes through the same
//! path as a pushed delete, unless a local write of it still waits to reach
//! Origin.
//!
//! Origin reads a KV collection's snapshot from its KV engine, with each row
//! keyed by its key. So a KV row the snapshot lacks leaves this replica the
//! same way a document row does.

use std::collections::{HashMap, HashSet};

use nodedb_types::error::{NodeDbError, NodeDbResult};
use nodedb_types::value::Value;

use crate::nodedb::convert::loro_value_to_value;
use crate::nodedb::core::NodeDbLite;
use crate::nodedb::lock_ext::LockExt;
use crate::storage::engine::StorageEngine;
use crate::sync::RemoteRow;
use crate::sync::shape_snapshot::{ShapeRowScope, ShapeSnapshotApplied, SnapshotRow};

impl<S: StorageEngine> NodeDbLite<S> {
    /// Replace one document shape's rows on `collection` with `rows`.
    pub(crate) async fn apply_shape_snapshot_rows(
        &self,
        collection: &str,
        rows: Vec<SnapshotRow>,
        scope: &ShapeRowScope,
    ) -> NodeDbResult<ShapeSnapshotApplied> {
        let mut outcome = ShapeSnapshotApplied::default();
        for row in &rows {
            // Each row's history version takes its stored Origin interval.
            self.apply_remote_row(collection, &row.id, row.as_remote_row())
                .await?;
            outcome.applied += 1;
        }
        let in_snapshot: HashSet<&str> = rows.iter().map(|row| row.id.as_str()).collect();
        let leaving = if self.is_kv_collection(collection).await? {
            self.kv_rows_leaving_shape(collection, &in_snapshot, scope)
                .await?
        } else {
            self.rows_leaving_shape(collection, &in_snapshot, scope)?
        };
        for document_id in &leaving {
            self.apply_remote_row(collection, document_id, RemoteRow::Delete)
                .await?;
            outcome.removed += 1;
        }
        Ok(outcome)
    }

    /// The local KV keys of `collection` the snapshot lacks that leave with
    /// it: the scope covers the row, and no local write of the key waits to
    /// reach Origin.
    async fn kv_rows_leaving_shape(
        &self,
        collection: &str,
        in_snapshot: &HashSet<&str>,
        scope: &ShapeRowScope,
    ) -> NodeDbResult<Vec<String>> {
        // The keys are read before the unsent writes, so a write that lands
        // between the two reads counts as unsent and keeps its row.
        let keys = self.kv_keys(collection).await?;
        let unsent = match &self.kv_outbound {
            Some(queue) => queue
                .pending_keys(collection)
                .await
                .map_err(NodeDbError::from)?,
            None => HashSet::new(),
        };
        let mut leaving = Vec::new();
        for key in keys {
            if in_snapshot.contains(key.as_str()) || unsent.contains(key.as_bytes()) {
                continue;
            }
            let Some(body) = self.kv_get(collection, &key).await? else {
                continue;
            };
            if scope.removes(&kv_row_fields(&key, &body)?) {
                leaving.push(key);
            }
        }
        Ok(leaving)
    }

    /// The local rows of `collection` the snapshot lacks that leave with it:
    /// the shape covers each, no other held shape does, and no local write
    /// of it waits to reach Origin. A local row that does not read as a
    /// document fails the apply, and no row leaves.
    fn rows_leaving_shape(
        &self,
        collection: &str,
        in_snapshot: &HashSet<&str>,
        scope: &ShapeRowScope,
    ) -> NodeDbResult<Vec<String>> {
        let crdt = self.crdt.lock_or_recover();
        let unsent: HashSet<&str> = crdt
            .pending_deltas()
            .iter()
            .filter(|delta| delta.collection == collection)
            .map(|delta| delta.document_id.as_str())
            .collect();
        let mut leaving = Vec::new();
        for id in crdt.list_ids(collection) {
            if in_snapshot.contains(id.as_str()) || unsent.contains(id.as_str()) {
                continue;
            }
            let Some(row) = crdt.read(collection, &id) else {
                continue;
            };
            if let Value::Object(fields) = loro_value_to_value(&row)?
                && scope.removes(&fields)
            {
                leaving.push(id);
            }
        }
        Ok(leaving)
    }
}

/// The `{key, value…}` row a stored KV body reads as: a map body's columns,
/// or a raw body as `value`, with the key added.
fn kv_row_fields(key: &str, body: &[u8]) -> NodeDbResult<HashMap<String, Value>> {
    let mut fields =
        match crate::query::kv_ops::body::decode_kv_map(body).map_err(NodeDbError::from)? {
            Some(columns) => columns,
            None => HashMap::from([(
                "value".to_string(),
                Value::String(String::from_utf8_lossy(body).into_owned()),
            )]),
        };
    fields
        .entry("key".to_string())
        .or_insert_with(|| Value::String(key.to_string()));
    Ok(fields)
}

#[cfg(test)]
mod tests {
    use nodedb_types::filter::MetadataFilter;
    use nodedb_types::sync::shape::{ShapeDefinition, ShapeType};

    use crate::storage::pagedb_storage::PagedbStorageMem;
    use crate::sync::SyncDelegate;
    use crate::sync::shape_snapshot::decode_snapshot_rows;

    use super::*;

    fn body(status: &str) -> Vec<u8> {
        nodedb_types::json_to_msgpack(&serde_json::json!({"status": status})).expect("encode row")
    }

    fn snapshot(rows: &[(&str, &str)]) -> Vec<SnapshotRow> {
        let rows: Vec<serde_json::Value> = rows
            .iter()
            .map(|(id, status)| {
                serde_json::json!({
                    "id": id,
                    "data": {"status": status},
                    "valid_from_ms": i64::MIN,
                    "valid_until_ms": i64::MAX,
                })
            })
            .collect();
        let bytes =
            nodedb_types::json_to_msgpack(&serde_json::Value::Array(rows)).expect("encode rows");
        decode_snapshot_rows(&bytes).expect("decode rows")
    }

    fn shape(id: &str, predicate: Vec<u8>) -> ShapeDefinition {
        ShapeDefinition {
            shape_id: id.into(),
            tenant_id: 1,
            shape_type: ShapeType::Document {
                collection: "orders".into(),
                predicate,
            },
            description: String::new(),
            field_filter: Vec::new(),
        }
    }

    fn status_is(status: &str) -> Vec<u8> {
        zerompk::to_msgpack_vec(&MetadataFilter::Eq {
            field: "status".into(),
            value: Value::String(status.into()),
        })
        .expect("encode predicate")
    }

    async fn open_db() -> std::sync::Arc<NodeDbLite<PagedbStorageMem>> {
        let storage = PagedbStorageMem::open_in_memory()
            .await
            .expect("open in-memory storage");
        NodeDbLite::open(storage).await.expect("open NodeDbLite")
    }

    /// A resync snapshot for a shape the replica already holds replaces its
    /// rows: a row deleted on Origin while the replica was not told leaves,
    /// and the snapshot's rows land.
    #[tokio::test]
    async fn snapshot_replaces_the_rows_of_a_held_shape() {
        let db = open_db().await;
        for (id, status) in [("kept", "open"), ("gone", "open")] {
            db.apply_remote_row("orders", id, RemoteRow::all_time(&body(status)))
                .await
                .expect("seed synced row");
        }
        let shapes = [shape("open", status_is("open"))];
        let (_, scope) = ShapeRowScope::for_snapshot("open", shapes.iter()).expect("scope");

        let applied = SyncDelegate::apply_shape_snapshot(
            db.as_ref(),
            "orders",
            snapshot(&[("kept", "open"), ("new", "open")]),
            &scope,
        )
        .await
        .expect("apply snapshot");

        assert_eq!(
            applied,
            ShapeSnapshotApplied {
                applied: 2,
                removed: 1
            }
        );
        let crdt = db.crdt.lock_or_recover();
        assert!(crdt.exists("orders", "kept"));
        assert!(crdt.exists("orders", "new"));
        assert!(
            !crdt.exists("orders", "gone"),
            "a row Origin deleted stayed on the replica"
        );
    }

    /// Rows outside the shape, rows another held shape covers, and rows with
    /// a local write still waiting for Origin all stay.
    #[tokio::test]
    async fn snapshot_keeps_rows_it_does_not_speak_for() {
        let db = open_db().await;
        for (id, status) in [("closed", "closed"), ("shared", "open")] {
            db.apply_remote_row("orders", id, RemoteRow::all_time(&body(status)))
                .await
                .expect("seed synced row");
        }
        db.crdt
            .lock_or_recover()
            .upsert(
                "orders",
                "unsent",
                &[("status", loro::LoroValue::String("open".into()))],
            )
            .expect("local write");

        let shapes = [shape("open", status_is("open")), shape("all", Vec::new())];
        let (_, covered) = ShapeRowScope::for_snapshot("open", shapes.iter()).expect("scope");
        let applied =
            SyncDelegate::apply_shape_snapshot(db.as_ref(), "orders", Vec::new(), &covered)
                .await
                .expect("apply snapshot");
        assert_eq!(applied.removed, 0, "the `all` shape still covers every row");

        let only_open = [shape("open", status_is("open"))];
        let (_, scope) = ShapeRowScope::for_snapshot("open", only_open.iter()).expect("scope");
        let applied = SyncDelegate::apply_shape_snapshot(db.as_ref(), "orders", Vec::new(), &scope)
            .await
            .expect("apply snapshot");

        assert_eq!(applied.removed, 1);
        let crdt = db.crdt.lock_or_recover();
        assert!(
            crdt.exists("orders", "closed"),
            "a row outside the shape left"
        );
        assert!(
            crdt.exists("orders", "unsent"),
            "a row with an unsent local write left"
        );
        assert!(!crdt.exists("orders", "shared"));
    }

    async fn open_synced_db() -> std::sync::Arc<NodeDbLite<PagedbStorageMem>> {
        let storage = PagedbStorageMem::open_in_memory()
            .await
            .expect("open in-memory storage");
        let config = crate::LiteConfig {
            auto_flush_ms: 0,
            sync_enabled: true,
            ..crate::LiteConfig::default()
        };
        NodeDbLite::open_with_config(storage, config)
            .await
            .expect("open NodeDbLite")
    }

    fn kv_row(key: &str, v: &str) -> Vec<u8> {
        nodedb_types::json_to_msgpack(&serde_json::json!({"key": key, "v": v}))
            .expect("encode kv row")
    }

    /// A collection resync replaces a KV collection's rows: a key deleted on
    /// Origin while its push was dropped leaves, and a key with a local write
    /// still waiting for Origin stays.
    #[tokio::test]
    async fn collection_resync_removes_a_deleted_kv_row() {
        use nodedb_client::NodeDb;

        let db = open_synced_db().await;
        db.execute_sql(
            "CREATE COLLECTION prefs (key TEXT PRIMARY KEY, v TEXT) WITH (engine='kv')",
            &[],
        )
        .await
        .expect("create kv collection");
        for key in ["kept", "gone"] {
            db.apply_remote_row("prefs", key, RemoteRow::all_time(&kv_row(key, "synced")))
                .await
                .expect("seed synced row");
        }
        db.execute_sql("INSERT INTO prefs (key, v) VALUES ('unsent', 'local')", &[])
            .await
            .expect("local write");

        let applied = SyncDelegate::apply_shape_snapshot(
            db.as_ref(),
            "prefs",
            vec![SnapshotRow {
                id: "kept".to_string(),
                body: kv_row("kept", "synced"),
                valid_from_ms: i64::MIN,
                valid_until_ms: i64::MAX,
                crdt_bytes: None,
            }],
            &ShapeRowScope::whole_collection(),
        )
        .await
        .expect("apply collection resync");

        assert_eq!(applied.removed, 1);
        assert!(db.kv_get("prefs", "kept").await.expect("read").is_some());
        assert!(
            db.kv_get("prefs", "gone").await.expect("read").is_none(),
            "a KV row deleted on Origin stayed"
        );
        assert!(
            db.kv_get("prefs", "unsent").await.expect("read").is_some(),
            "a KV row with an unsent local write left"
        );
    }

    /// A definition family's resync replaces the family's rows: a
    /// definition the resync lacks leaves. A resync with no row, doc_count
    /// 0, leaves the family empty.
    #[tokio::test]
    async fn an_admin_family_resync_replaces_the_family_rows() {
        const FAMILY: &str = "_alert_rules";
        let db = open_db().await;
        for id in ["cpu_high", "disk_full"] {
            db.apply_remote_row(FAMILY, id, RemoteRow::all_time(&body("enabled")))
                .await
                .expect("seed admin notice row");
        }

        let applied = SyncDelegate::apply_shape_snapshot(
            db.as_ref(),
            FAMILY,
            snapshot(&[("cpu_high", "disabled"), ("mem_high", "enabled")]),
            &ShapeRowScope::whole_collection(),
        )
        .await
        .expect("apply family resync");
        assert_eq!(
            applied,
            ShapeSnapshotApplied {
                applied: 2,
                removed: 1
            }
        );
        {
            let crdt = db.crdt.lock_or_recover();
            assert!(crdt.exists(FAMILY, "cpu_high"));
            assert!(crdt.exists(FAMILY, "mem_high"));
            assert!(
                !crdt.exists(FAMILY, "disk_full"),
                "a definition the resync lacks stayed"
            );
        }

        // Origin encodes an empty family as an empty envelope array.
        let empty = decode_snapshot_rows(&[0x90]).expect("decode empty resync");
        assert!(empty.is_empty());
        let applied = SyncDelegate::apply_shape_snapshot(
            db.as_ref(),
            FAMILY,
            empty,
            &ShapeRowScope::whole_collection(),
        )
        .await
        .expect("apply empty family resync");
        assert_eq!(applied.removed, 2);
        let crdt = db.crdt.lock_or_recover();
        for id in ["cpu_high", "mem_high", "disk_full"] {
            assert!(
                !crdt.exists(FAMILY, id),
                "'{id}' stayed after an empty resync"
            );
        }
    }

    /// A collection resync speaks for the whole collection: a row that every
    /// held shape covers leaves when the resync lacks it, though a shape
    /// snapshot of one of the shapes keeps it.
    #[tokio::test]
    async fn collection_resync_removes_a_row_several_shapes_cover() {
        let db = open_db().await;
        for (id, status) in [("kept", "open"), ("gone", "open")] {
            db.apply_remote_row("orders", id, RemoteRow::all_time(&body(status)))
                .await
                .expect("seed synced row");
        }
        let shapes = [shape("open", status_is("open")), shape("all", Vec::new())];
        let (_, one_shape) = ShapeRowScope::for_snapshot("open", shapes.iter()).expect("scope");
        let applied = SyncDelegate::apply_shape_snapshot(
            db.as_ref(),
            "orders",
            snapshot(&[("kept", "open")]),
            &one_shape,
        )
        .await
        .expect("apply shape snapshot");
        assert_eq!(applied.removed, 0, "the `all` shape keeps the row");

        let applied = SyncDelegate::apply_shape_snapshot(
            db.as_ref(),
            "orders",
            snapshot(&[("kept", "open")]),
            &ShapeRowScope::whole_collection(),
        )
        .await
        .expect("apply collection resync");

        assert_eq!(applied.removed, 1);
        let crdt = db.crdt.lock_or_recover();
        assert!(crdt.exists("orders", "kept"));
        assert!(!crdt.exists("orders", "gone"));
    }
}
