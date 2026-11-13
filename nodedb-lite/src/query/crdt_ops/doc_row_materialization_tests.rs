// SPDX-License-Identifier: Apache-2.0

use super::*;
use loro::{Container, ContainerID, ContainerTrait, LoroDoc, ValueOrContainer};

async fn assert_current<S: StorageEngine>(db: &NodeDbLite<S>, expected: &HashMap<String, Value>) {
    let engine = &db.query_engine;
    let document = db
        .document_get("docs", "d1")
        .await
        .expect("API read")
        .expect("document");
    assert_eq!(&document.fields, expected);
    for result in [
        crate::query::document_ops::reads::point_get(engine, "docs", "d1")
            .await
            .expect("point read"),
        crate::query::document_ops::reads::scan(engine, "docs", 10, 0)
            .await
            .expect("scan"),
        crate::query::document_ops::reads::range_scan(engine, "docs", "body", None, None, 10)
            .await
            .expect("range"),
    ] {
        assert_eq!(result.rows.len(), 1);
        let Value::Bytes(bytes) = &result.rows[0][1] else {
            panic!("document bytes")
        };
        let fields = crate::nodedb::convert::decode_document_fields(bytes).expect("typed document");
        assert_eq!(fields, *expected);
    }
    let projected = db
        .execute_sql("SELECT metadata, tags, body FROM docs", &[])
        .await
        .expect("SQL scan");
    assert_eq!(
        projected.rows,
        vec![vec![
            expected["metadata"].clone(),
            expected["tags"].clone(),
            expected["body"].clone()
        ]]
    );
    let physical = crate::query::crdt_ops::read::handle_read(engine, "docs", "d1")
        .await
        .expect("CRDT read");
    let Value::String(json) = &physical.rows[0][0] else {
        panic!("API JSON")
    };
    let row: serde_json::Value = sonic_rs::from_str(json).expect("JSON response");
    assert_eq!(row["body"], serde_json::json!("native searchabletext"));
    assert_eq!(row["metadata"]["integer"], serde_json::json!(i64::MAX));
    let crdt = engine.crdt.lock().expect("crdt");
    assert_eq!(crdt.scan_documents("docs").len(), 1);
    assert_eq!(
        crate::index::rebuild::crdt_rows(&crdt, "docs").expect("rows"),
        vec![("d1".into(), Value::Object(expected.clone()))]
    );
}

async fn assert_text<S: StorageEngine>(db: &NodeDbLite<S>) {
    let params = nodedb_types::text_search::TextSearchParams::default();
    let found = db
        .text_search("docs", "body", "searchabletext", 10, params, None)
        .await
        .expect("text field");
    assert_eq!(found.len(), 1);
    assert_eq!(found[0].id, "d1");
    let nested = db
        .text_search("docs", "", "nestedonlyterm", 10, params, None)
        .await
        .expect("nested policy");
    assert!(nested.is_empty());
}

#[tokio::test]
async fn native_document_reads_and_text_keep_current_rebuild_and_reopen_parity() {
    let directory = tempfile::tempdir().expect("directory");
    let expected;
    {
        let storage =
            crate::PagedbStorageDefault::open(directory.path(), crate::Encryption::Plaintext)
                .await
                .expect("storage");
        let db = NodeDbLite::open_with_config(
            storage,
            LiteConfig {
                auto_flush_ms: 0,
                sync_enabled: false,
                ..LiteConfig::default()
            },
        )
        .await
        .expect("open");
        db.execute_sql("CREATE COLLECTION docs WITH (crdt=true)", &[])
            .await
            .expect("collection");
        let mut fields = super::projection::seed_native(&db.query_engine);
        write(
            &db.query_engine,
            Route::Physical,
            "d1",
            Some((r#"{"v":"changed"}"#, true)),
        )
        .await
        .expect("materializing write");
        fields.insert("v".into(), Value::String("changed".into()));
        expected = fields;
        assert_current(&db, &expected).await;
        assert_text(&db).await;
        db.rebuild_text_indices().await.expect("cold text rebuild");
        assert_text(&db).await;
        db.flush().await.expect("flush");
        db.shutdown().await;
    }
    let storage = crate::PagedbStorageDefault::open(directory.path(), crate::Encryption::Plaintext)
        .await
        .expect("reopen storage");
    let db = NodeDbLite::open_with_config(
        storage,
        LiteConfig {
            auto_flush_ms: 0,
            sync_enabled: false,
            ..LiteConfig::default()
        },
    )
    .await
    .expect("reopen");
    assert_current(&db, &expected).await;
    assert_text(&db).await;
    db.shutdown().await;
}

#[tokio::test]
async fn native_document_history_and_range_envelopes_keep_binary_after_reopen() {
    let directory = tempfile::tempdir().expect("directory");
    let fields = HashMap::from([
        ("binary".into(), Value::Bytes(vec![0, 128, 255])),
        (
            "nested".into(),
            Value::Object(HashMap::from([
                ("binary".into(), Value::Bytes(vec![255, 0])),
                ("integer".into(), Value::Integer(i64::MAX)),
            ])),
        ),
    ]);
    for reopen in [false, true] {
        let storage =
            crate::PagedbStorageDefault::open(directory.path(), crate::Encryption::Plaintext)
                .await
                .expect("storage");
        let db = NodeDbLite::open_with_config(
            storage,
            LiteConfig {
                auto_flush_ms: 0,
                sync_enabled: false,
                ..LiteConfig::default()
            },
        )
        .await
        .expect("open");
        if !reopen {
            db.execute_sql("CREATE COLLECTION docs WITH (bitemporal=true)", &[])
                .await
                .expect("collection");
            let mut doc = nodedb_types::document::Document::new("d1");
            doc.fields = fields.clone();
            db.document_put("docs", doc)
                .await
                .expect("typed history put");
        }
        let document = db
            .document_get("docs", "d1")
            .await
            .expect("history get")
            .expect("document");
        assert_eq!(document.fields, fields);
        let historical = db
            .execute_sql(
                "SELECT binary, nested FROM docs AS OF SYSTEM TIME NULL",
                &[],
            )
            .await
            .expect("historical typed read");
        assert_eq!(
            historical.rows,
            vec![vec![fields["binary"].clone(), fields["nested"].clone()]]
        );
        let current = db
            .execute_sql(
                "SELECT binary, nested FROM docs WHERE id >= 'd1' AND id <= 'd1'",
                &[],
            )
            .await
            .expect("native range read");
        assert_eq!(current.rows, historical.rows);
        let raw = crate::query::document_ops::history_reads::point_get_at(
            &db.query_engine,
            "docs",
            "d1",
            nodedb_types::SystemTimeScope::AsOf(crate::runtime::now_millis_i64()),
            None,
        )
        .await
        .expect("native history envelope");
        assert_eq!(raw.columns, ["id", "data"]);
        let Value::Bytes(body) = &raw.rows[0][1] else {
            panic!("native body")
        };
        assert_eq!(
            crate::nodedb::convert::decode_document_fields(body).expect("fields"),
            fields
        );
        db.flush().await.expect("flush");
        db.shutdown().await;
    }
}

fn native_row_ids<S: StorageEngine>(engine: &LiteQueryEngine<S>) -> Vec<ContainerID> {
    let doc = LoroDoc::new();
    doc.import(
        &engine
            .crdt
            .lock()
            .expect("crdt")
            .export_snapshot("docs")
            .expect("snapshot"),
    )
    .expect("snapshot import");
    let Some(ValueOrContainer::Container(Container::Map(row))) = doc.get_map("docs").get("d1")
    else {
        panic!("native row map");
    };
    let Some(ValueOrContainer::Container(Container::Map(metadata))) = row.get("metadata") else {
        panic!("native metadata map");
    };
    let Some(ValueOrContainer::Container(Container::List(tags))) = row.get("tags") else {
        panic!("native tags list");
    };
    let Some(ValueOrContainer::Container(Container::Text(body))) = row.get("body") else {
        panic!("native body text");
    };
    vec![row.id(), metadata.id(), tags.id(), body.id()]
}

#[tokio::test]
async fn native_text_predicates_target_updates_and_deletes_without_replacing_unassigned_containers()
{
    for definition in [
        "CREATE COLLECTION docs",
        "CREATE COLLECTION docs WITH (crdt=true)",
        "CREATE COLLECTION docs WITH (bitemporal=true)",
        "CREATE COLLECTION docs WITH (crdt=true, bitemporal=true)",
    ] {
        let engine = crate::query::engine::test_engine().await;
        engine.execute_sql(definition).await.expect("collection");
        let mut expected = super::projection::seed_native(&engine);
        let ids = native_row_ids(&engine);
        write(
            &engine,
            Route::Direct,
            "d1",
            Some((r#"{"v":"original"}"#, true)),
        )
        .await
        .expect("initial native document commit");
        assert_eq!(native_row_ids(&engine), ids, "{definition}");
        write(
            &engine,
            Route::Direct,
            "other",
            Some((r#"{"v":"untouched","body":"different text"}"#, false)),
        )
        .await
        .expect("nonmatching document");
        let unrelated = engine
            .crdt
            .lock()
            .expect("crdt")
            .read_document("docs", "other");
        let selected = engine
            .execute_sql("SELECT v FROM docs WHERE body = 'native searchabletext'")
            .await
            .expect("native SELECT predicate");
        assert_eq!(
            selected.rows,
            vec![vec![Value::String("original".into())]],
            "{definition}"
        );
        let updated = engine
            .execute_sql("UPDATE docs SET v = 'changed' WHERE body = 'native searchabletext'")
            .await
            .expect("native UPDATE predicate");
        assert_eq!(updated.rows_affected, 1, "{definition}");
        expected.insert("v".into(), Value::String("changed".into()));
        assert_eq!(
            engine
                .crdt
                .lock()
                .expect("crdt")
                .read_document("docs", "d1")
                .as_ref()
                .map(|row| loro_value_to_value(row).expect("typed row")),
            Some(Value::Object(expected))
        );
        assert_eq!(native_row_ids(&engine), ids);
        assert_eq!(
            engine
                .crdt
                .lock()
                .expect("crdt")
                .read_document("docs", "other"),
            unrelated
        );
        let deleted = engine
            .execute_sql("DELETE FROM docs WHERE body = 'native searchabletext'")
            .await
            .expect("native DELETE predicate");
        assert_eq!(deleted.rows_affected, 1, "{definition}");
        assert!(!engine.crdt.lock().expect("crdt").exists("docs", "d1"));
        assert_eq!(
            engine
                .crdt
                .lock()
                .expect("crdt")
                .read_document("docs", "other"),
            unrelated
        );
        let absent = engine
            .execute_sql("DELETE FROM docs WHERE body = 'native searchabletext'")
            .await
            .expect("absent native predicate");
        assert_eq!(absent.rows_affected, 0);
    }
}
