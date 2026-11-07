//! Public metadata replacement and identity-provenance lifecycle coverage.

use nodedb_types::Namespace;
use nodedb_types::columnar::{ColumnDef, ColumnType, StrictSchema};

use crate::PagedbStorageMem;
use crate::nodedb::core::NodeDbLite;
use crate::storage::engine::StorageEngine;

use super::identity::{DECLARATION_RECORDED, declaration_marker_key};

#[tokio::test]
async fn public_replacement_drop_and_recreate_clear_identity_provenance() {
    let storage = PagedbStorageMem::open_in_memory().await.expect("storage");
    let db = NodeDbLite::open(storage).await.expect("database");
    let name = "records";
    let marker = declaration_marker_key(name);
    db.create_collection(name, &[])
        .await
        .expect("create document");
    db.storage
        .put(Namespace::Meta, &marker, DECLARATION_RECORDED)
        .await
        .expect("seed provenance");
    db.create_collection(name, &[])
        .await
        .expect("replace document metadata");
    assert!(
        db.storage
            .get(Namespace::Meta, &marker)
            .await
            .expect("provenance")
            .is_none()
    );

    db.storage
        .put(Namespace::Meta, &marker, DECLARATION_RECORDED)
        .await
        .expect("seed provenance");
    let schema = StrictSchema::new(vec![
        ColumnDef::required("key", ColumnType::String).with_primary_key(),
        ColumnDef::nullable("value", ColumnType::Bytes),
    ])
    .expect("schema");
    db.create_kv_collection(
        name,
        &nodedb_types::KvConfig {
            schema,
            ttl: None,
            capacity_hint: 0,
            inline_threshold: nodedb_types::KV_DEFAULT_INLINE_THRESHOLD,
        },
    )
    .await
    .expect("replace KV metadata");
    assert!(
        db.storage
            .get(Namespace::Meta, &marker)
            .await
            .expect("provenance")
            .is_none()
    );

    db.storage
        .put(Namespace::Meta, &marker, DECLARATION_RECORDED)
        .await
        .expect("seed provenance");
    db.drop_collection(name).await.expect("drop");
    assert!(
        db.storage
            .get(Namespace::Meta, &marker)
            .await
            .expect("provenance")
            .is_none()
    );
    assert!(
        db.storage
            .get(Namespace::Meta, b"collection:records")
            .await
            .expect("metadata")
            .is_none()
    );
    db.create_collection(name, &[]).await.expect("recreate");
    assert!(
        db.storage
            .get(Namespace::Meta, &marker)
            .await
            .expect("provenance")
            .is_none()
    );
}
