// SPDX-License-Identifier: Apache-2.0

//! Integration tests for document CAS (`document_get_with_version` and
//! `document_put_if_version`) on `NodeDbLite`.

use nodedb_client::NodeDb;
use nodedb_lite::{NodeDbLite, PagedbStorageMem};
use nodedb_types::document::Document;
use nodedb_types::value::Value;

async fn open_db() -> std::sync::Arc<NodeDbLite<PagedbStorageMem>> {
    let storage = PagedbStorageMem::open_in_memory().await.unwrap();
    NodeDbLite::open(storage).await.unwrap()
}

fn make_doc(id: &str, name: &str) -> Document {
    let mut doc = Document::new(id);
    doc.set("name", Value::String(name.to_owned()));
    doc
}

#[tokio::test]
async fn insert_if_absent_and_version_field_hidden() {
    let db = open_db().await;

    assert_eq!(
        db.document_get_with_version("items", "k1").await.unwrap(),
        None
    );

    let inserted = db
        .document_put_if_version("items", make_doc("k1", "first"), 0)
        .await
        .unwrap();
    assert!(inserted);

    let duplicate = db
        .document_put_if_version("items", make_doc("k1", "second"), 0)
        .await
        .unwrap();
    assert!(!duplicate);

    let (doc, version) = db
        .document_get_with_version("items", "k1")
        .await
        .unwrap()
        .expect("document must exist");
    assert_eq!(version, 1);
    assert_eq!(
        doc.fields.get("name"),
        Some(&Value::String("first".to_owned()))
    );
    assert!(!doc.fields.contains_key("__nodedb_cas_version"));

    let plain_doc = db
        .document_get("items", "k1")
        .await
        .unwrap()
        .expect("document must exist");
    assert!(!plain_doc.fields.contains_key("__nodedb_cas_version"));
}

#[tokio::test]
async fn cas_update_checks_exact_version() {
    let db = open_db().await;

    assert!(
        db.document_put_if_version("items", make_doc("k1", "v1"), 0)
            .await
            .unwrap()
    );

    let updated = db
        .document_put_if_version("items", make_doc("k1", "v2"), 1)
        .await
        .unwrap();
    assert!(updated);

    let stale = db
        .document_put_if_version("items", make_doc("k1", "stale"), 1)
        .await
        .unwrap();
    assert!(!stale);

    let (doc, version) = db
        .document_get_with_version("items", "k1")
        .await
        .unwrap()
        .expect("document must exist");
    assert_eq!(version, 2);
    assert_eq!(
        doc.fields.get("name"),
        Some(&Value::String("v2".to_owned()))
    );
}

#[tokio::test]
async fn plain_put_bumps_version_and_invalidates_stale_cas() {
    let db = open_db().await;

    assert!(
        db.document_put_if_version("items", make_doc("k1", "v1"), 0)
            .await
            .unwrap()
    );
    assert!(
        db.document_put_if_version("items", make_doc("k1", "v2"), 1)
            .await
            .unwrap()
    );

    db.document_put("items", make_doc("k1", "v3"))
        .await
        .unwrap();

    let (doc, version) = db
        .document_get_with_version("items", "k1")
        .await
        .unwrap()
        .expect("document must exist");
    assert_eq!(version, 3);
    assert_eq!(
        doc.fields.get("name"),
        Some(&Value::String("v3".to_owned()))
    );

    let stale = db
        .document_put_if_version("items", make_doc("k1", "stale"), 2)
        .await
        .unwrap();
    assert!(!stale);
}

#[tokio::test]
async fn delete_allows_reinsert_with_version_zero() {
    let db = open_db().await;

    assert!(
        db.document_put_if_version("items", make_doc("k1", "v1"), 0)
            .await
            .unwrap()
    );
    db.document_delete("items", "k1").await.unwrap();
    assert_eq!(
        db.document_get_with_version("items", "k1").await.unwrap(),
        None
    );

    let reinserted = db
        .document_put_if_version("items", make_doc("k1", "reborn"), 0)
        .await
        .unwrap();
    assert!(reinserted);

    let (doc, version) = db
        .document_get_with_version("items", "k1")
        .await
        .unwrap()
        .expect("document must exist");
    assert_eq!(version, 1);
    assert_eq!(
        doc.fields.get("name"),
        Some(&Value::String("reborn".to_owned()))
    );
}

#[tokio::test]
async fn sql_select_does_not_expose_cas_version_field() {
    let db = open_db().await;

    assert!(
        db.document_put_if_version("items", make_doc("k1", "v1"), 0)
            .await
            .unwrap()
    );
    assert!(
        db.document_put_if_version("items", make_doc("k1", "v2"), 1)
            .await
            .unwrap()
    );

    let res = db.execute_sql("SELECT * FROM items", &[]).await.unwrap();
    assert_eq!(res.rows.len(), 1);
    assert!(!res.columns.iter().any(|c| c == "__nodedb_cas_version"));
    for cell in &res.rows[0] {
        if let Value::Bytes(bytes) = cell {
            let decoded = nodedb_types::decode_object(bytes).unwrap();
            if let Value::Object(map) = decoded {
                assert!(
                    !map.contains_key("__nodedb_cas_version"),
                    "SQL row data leaked __nodedb_cas_version"
                );
            }
        }
    }
}
