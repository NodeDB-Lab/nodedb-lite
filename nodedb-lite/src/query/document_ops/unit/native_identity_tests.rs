// SPDX-License-Identifier: Apache-2.0

use std::collections::HashMap;

use nodedb_client::NodeDb;
use nodedb_types::collection::CollectionType;
use nodedb_types::collection_config::{PartitionStrategy, PrimaryEngine};
use nodedb_types::sync::wire::CollectionDescriptor;
use nodedb_types::{DatabaseId, Namespace, Value};

use crate::query::document_ops::unit::{
    DocumentMutation, DocumentTarget, DocumentWriteOptions, execute_coordinated,
};
use crate::storage::engine::StorageEngine;
use crate::{NodeDbLite, PagedbStorageMem};

fn body(name: &str, text: &str) -> Vec<u8> {
    zerompk::to_msgpack_vec(&Value::Object(HashMap::from([
        ("slug".into(), Value::String("custom-key".into())),
        ("name".into(), Value::String(name.into())),
        ("body".into(), Value::String(text.into())),
    ])))
    .expect("body")
}

#[tokio::test]
async fn declared_custom_key_row_upsert_keeps_scalar_and_text_hydration_on_one_identity() {
    let db = NodeDbLite::open(PagedbStorageMem::open_in_memory().await.expect("storage"))
        .await
        .expect("database");
    let descriptor = CollectionDescriptor {
        tenant_id: 0,
        database_id: DatabaseId::DEFAULT,
        name: "docs".into(),
        collection_type: CollectionType::document(),
        bitemporal: false,
        crdt: true,
        fields: vec![
            ("slug".into(), "string".into()),
            ("name".into(), "string".into()),
            ("body".into(), "string".into()),
        ],
        primary: PrimaryEngine::Document,
        vector_primary: None,
        partition_strategy: PartitionStrategy::CollectionHomed,
        declared_primary_key: vec!["slug".into()],
        descriptor_version: 1,
        added_columns: Vec::new(),
    };
    let metadata = crate::nodedb::CollectionMeta {
        name: "docs".into(),
        collection_type: "document".into(),
        created_at_ms: 0,
        fields: descriptor.fields.clone(),
        config_json: None,
        descriptor_json: Some(sonic_rs::to_string(&descriptor).expect("descriptor")),
        bitemporal: false,
        crdt: true,
        descriptor_version: 1,
        type_guards: Vec::new(),
    };
    db.storage
        .put(
            Namespace::Meta,
            b"collection:docs",
            &sonic_rs::to_vec(&metadata).expect("metadata"),
        )
        .await
        .expect("metadata put");
    db.execute_sql("CREATE INDEX by_name ON docs(name)", &[])
        .await
        .expect("scalar index");
    for mutation in [
        DocumentMutation::Insert {
            id: DocumentTarget::Row,
            body: body("before", "beforetoken"),
            if_absent: false,
            valid_time: Default::default(),
        },
        DocumentMutation::Upsert {
            id: DocumentTarget::Row,
            body: body("after", "aftertoken"),
            on_conflict_updates: Vec::new(),
            valid_time: Default::default(),
        },
    ] {
        execute_coordinated(
            &db.query_engine,
            None,
            "docs",
            vec![mutation],
            DocumentWriteOptions::local("UPSERT"),
        )
        .await
        .expect("row write");
    }
    let document = db
        .document_get("docs", "custom-key")
        .await
        .expect("read")
        .expect("custom identity");
    assert_eq!(
        document.fields.get("name"),
        Some(&Value::String("after".into()))
    );
    assert!(!document.fields.contains_key("id"));
    let indexed = db
        .execute_sql("SELECT body FROM docs WHERE name = 'after'", &[])
        .await
        .expect("scalar hydration");
    assert_eq!(indexed.rows, [vec![Value::String("aftertoken".into())]]);
    assert!(
        db.execute_sql("SELECT body FROM docs WHERE name = 'before'", &[])
            .await
            .expect("old scalar entries")
            .rows
            .is_empty()
    );
    let hits = db
        .text_search("docs", "body", "aftertoken", 10, Default::default(), None)
        .await
        .expect("text hydration");
    assert_eq!(
        hits.iter().map(|hit| hit.id.as_str()).collect::<Vec<_>>(),
        ["custom-key"]
    );
    assert!(
        db.text_search("docs", "body", "beforetoken", 10, Default::default(), None)
            .await
            .expect("old text entries")
            .is_empty()
    );
    let updates = vec![(
        "slug".into(),
        nodedb_physical::physical_plan::UpdateValue::Literal(
            zerompk::to_msgpack_vec(&Value::String("other".into())).expect("assignment"),
        ),
    )];
    let denied = execute_coordinated(
        &db.query_engine,
        None,
        "docs",
        vec![DocumentMutation::Update {
            id: "custom-key".into(),
            updates,
            valid_time: Default::default(),
        }],
        DocumentWriteOptions::local("UPDATE"),
    )
    .await;
    assert!(matches!(
        denied,
        Err(crate::error::LiteError::BadRequest { .. })
    ));
    db.shutdown().await;
}
