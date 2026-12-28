// SPDX-License-Identifier: Apache-2.0

use std::collections::HashMap;

use nodedb_client::NodeDb;
use nodedb_types::document::Document;
use nodedb_types::value::Value;

use crate::NodeDbLite;
use crate::storage::pagedb_storage::PagedbStorageMem;
use crate::sync::RemoteRow;

fn image(id: &str, title: &str, note: &str) -> Vec<u8> {
    let row: HashMap<String, Value> = [("id", id), ("title", title), ("note", note)]
        .into_iter()
        .map(|(k, v)| (k.to_string(), Value::String(v.to_string())))
        .collect();
    nodedb_types::value_to_msgpack(&Value::Object(row)).unwrap()
}

fn assert_all_deltas_self_contained(db: &NodeDbLite<PagedbStorageMem>) {
    let origin = loro::LoroDoc::new();
    for delta in db.pending_crdt_deltas().unwrap() {
        let status = origin.import(&delta.delta_bytes).unwrap();
        assert!(
            status.pending.is_none(),
            "delta for {} has missing ops: {:?}",
            delta.document_id,
            status.pending
        );
    }
}

async fn check_local_writes_on_synced_row(ddl: &str) {
    let db = NodeDbLite::open(PagedbStorageMem::open_in_memory().await.unwrap())
        .await
        .unwrap();
    db.execute_sql(ddl, &[]).await.unwrap();
    for i in 1..4 {
        let id = format!("other{i}");
        db.apply_remote_row("c", &id, RemoteRow::all_time(&image(&id, "v0", "n0")))
            .await
            .unwrap();
    }
    db.apply_remote_row("c", "x", RemoteRow::all_time(&image("x", "v1", "n1")))
        .await
        .unwrap();
    assert_eq!(db.health().engines.pending_deltas, 0);

    db.execute_sql("UPDATE c SET note = 'n2' WHERE id = 'x'", &[])
        .await
        .unwrap();
    let doc = db.document_get("c", "x").await.unwrap().unwrap();
    assert_eq!(doc.fields.get("title"), Some(&Value::String("v1".into())));
    assert_eq!(doc.fields.get("note"), Some(&Value::String("n2".into())));

    let mut replacement = Document::new("x");
    replacement.set("title", Value::String("v2".into()));
    replacement.set("note", Value::String("n3".into()));
    db.document_put("c", replacement).await.unwrap();
    let doc = db.document_get("c", "x").await.unwrap().unwrap();
    assert_eq!(doc.fields.get("title"), Some(&Value::String("v2".into())));
    assert_eq!(doc.fields.get("note"), Some(&Value::String("n3".into())));

    db.document_delete("c", "x").await.unwrap();
    assert!(db.document_get("c", "x").await.unwrap().is_none());

    let mut y = Document::new("y");
    y.set("note", Value::String("local".into()));
    db.document_put("c", y).await.unwrap();

    assert_all_deltas_self_contained(&db);
}

async fn check_direct_delete_of_remote_row(ddl: &str) {
    let db = NodeDbLite::open(PagedbStorageMem::open_in_memory().await.unwrap())
        .await
        .unwrap();
    db.execute_sql(ddl, &[]).await.unwrap();
    db.apply_remote_row("c", "x", RemoteRow::all_time(&image("x", "v1", "n1")))
        .await
        .unwrap();
    assert_eq!(db.health().engines.pending_deltas, 0);
    assert!(db.document_get("c", "x").await.unwrap().is_some());

    db.document_delete("c", "x").await.unwrap();
    assert!(db.document_get("c", "x").await.unwrap().is_none());
    assert!(db.health().engines.pending_deltas >= 1);
    assert_all_deltas_self_contained(&db);
}

#[tokio::test]
async fn local_writes_survive_on_remote_row_plain() {
    check_local_writes_on_synced_row("CREATE COLLECTION c").await;
}

#[tokio::test]
async fn local_writes_survive_on_remote_row_bitemporal() {
    check_local_writes_on_synced_row("CREATE COLLECTION c WITH (bitemporal = true)").await;
}

#[tokio::test]
async fn direct_delete_of_remote_row_plain() {
    check_direct_delete_of_remote_row("CREATE COLLECTION c").await;
}

#[tokio::test]
async fn direct_delete_of_remote_row_bitemporal() {
    check_direct_delete_of_remote_row("CREATE COLLECTION c WITH (bitemporal = true)").await;
}
