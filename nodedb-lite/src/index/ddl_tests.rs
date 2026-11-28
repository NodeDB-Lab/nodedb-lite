use std::collections::HashMap;

use nodedb_types::Namespace;
use nodedb_types::value::Value;

use super::*;
use crate::index::catalog::canonical_field;
use crate::storage::engine::KvPair;
use crate::storage::pagedb_storage::PagedbStorageMem;

/// Storage that holds nothing and rejects every write.
struct RejectingStorage;

fn rejected() -> LiteError {
    LiteError::Storage {
        detail: "writes rejected".into(),
    }
}

#[async_trait::async_trait]
impl StorageEngine for RejectingStorage {
    async fn get(&self, _: Namespace, _: &[u8]) -> Result<Option<Vec<u8>>, LiteError> {
        Ok(None)
    }
    async fn put(&self, _: Namespace, _: &[u8], _: &[u8]) -> Result<(), LiteError> {
        Err(rejected())
    }
    async fn delete(&self, _: Namespace, _: &[u8]) -> Result<(), LiteError> {
        Err(rejected())
    }
    async fn scan_prefix_from_budgeted(
        &self,
        _: Namespace,
        prefix: &[u8],
        after_key: Option<&[u8]>,
        max_records: usize,
        _: usize,
    ) -> Result<crate::storage::engine::PrefixScan, LiteError> {
        if max_records > 0 {
            crate::storage::engine::check_prefix_cursor(prefix, after_key)?;
        }
        Ok(crate::storage::engine::PrefixScan::default())
    }
    async fn scan_prefix(&self, _: Namespace, _: &[u8]) -> Result<Vec<KvPair>, LiteError> {
        Ok(Vec::new())
    }
    async fn batch_write(&self, _: &[WriteOp]) -> Result<(), LiteError> {
        Err(rejected())
    }
    async fn count(&self, _: Namespace) -> Result<u64, LiteError> {
        Ok(0)
    }
    async fn scan_range(&self, _: Namespace, _: &[u8], _: usize) -> Result<Vec<KvPair>, LiteError> {
        Ok(Vec::new())
    }
    async fn scan_keys_range(
        &self,
        _ns: Namespace,
        _start: Option<&[u8]>,
        _end: Option<&[u8]>,
        _limit: usize,
    ) -> Result<Vec<Vec<u8>>, LiteError> {
        Ok(Vec::new())
    }

    async fn scan_range_bounded(
        &self,
        _: Namespace,
        _: Option<&[u8]>,
        _: Option<&[u8]>,
        _: Option<usize>,
    ) -> Result<Vec<KvPair>, LiteError> {
        Ok(Vec::new())
    }
}

fn email_row(email: &str) -> Value {
    Value::Object(HashMap::from([(
        "email".to_string(),
        Value::String(email.into()),
    )]))
}

fn email_index(engine: IndexEngine) -> Arc<IndexDef> {
    let (path, is_array) = canonical_field("email");
    Arc::new(IndexDef {
        name: "idx_email".into(),
        collection: "users".into(),
        path,
        unique: true,
        case_insensitive: false,
        is_array,
        predicate: None,
        engine,
    })
}

/// The catalog still holds `before` on `users`, with its one entry.
fn assert_unchanged(catalog: &IndexCatalog, before: &IndexDef) {
    let def = catalog.def_named("idx_email").expect("definition kept");
    assert_eq!(def.collection, before.collection);
    assert_eq!(def.engine, before.engine);
    assert_eq!(
        catalog.lookup_eq(&def, &Value::String("a@x".into())),
        vec!["6b31"]
    );
}

#[tokio::test]
async fn a_rejected_write_leaves_durable_indexes_unchanged() {
    for engine in [IndexEngine::Strict, IndexEngine::KeyValue] {
        let catalog = IndexCatalog::new();
        let def = email_index(engine);
        catalog
            .install(Arc::clone(&def), [("6b31".to_string(), email_row("a@x"))])
            .expect("install");

        assert!(
            catalog
                .drop_index(&RejectingStorage, &CriticalCommits::default(), "idx_email")
                .await
                .is_err()
        );
        assert_unchanged(&catalog, &def);

        assert!(
            catalog
                .drop_collection_with(
                    &RejectingStorage,
                    &CriticalCommits::default(),
                    "users",
                    || async { Ok(Vec::new()) },
                    (),
                    None,
                )
                .await
                .is_err()
        );
        assert_unchanged(&catalog, &def);

        assert!(
            catalog
                .move_collection(
                    &RejectingStorage,
                    &CriticalCommits::default(),
                    "users",
                    IndexEngine::Document
                )
                .await
                .is_err()
        );
        assert_unchanged(&catalog, &def);
    }
}

#[tokio::test]
async fn a_stored_drop_reaches_memory() {
    let storage = PagedbStorageMem::open_in_memory().await.expect("storage");
    let catalog = IndexCatalog::new();
    let def = email_index(IndexEngine::Strict);
    catalog
        .install(def, [("6b31".to_string(), email_row("a@x"))])
        .expect("install");

    let dropped = catalog
        .drop_index(&storage, &CriticalCommits::default(), "idx_email")
        .await
        .expect("drop");

    assert!(dropped.is_some());
    assert!(catalog.def_named("idx_email").is_none());
}
#[tokio::test]
async fn queued_index_drop_wakes_on_source_fence_before_catalog_or_storage_changes() {
    let storage = Arc::new(PagedbStorageMem::open_in_memory().await.unwrap());
    let catalog = Arc::new(IndexCatalog::new());
    let registry = Arc::new(CriticalCommits::default());
    let def = email_index(IndexEngine::KeyValue);
    catalog
        .install(Arc::clone(&def), [("6b31".to_string(), email_row("a@x"))])
        .unwrap();
    let held = Arc::clone(&catalog.durable_ddl).read_owned().await;
    let dropping_catalog = Arc::clone(&catalog);
    let dropping_storage = Arc::clone(&storage);
    let dropping_registry = Arc::clone(&registry);
    let mut dropping = tokio::spawn(async move {
        dropping_catalog
            .drop_index(&*dropping_storage, &dropping_registry, "idx_email")
            .await
    });
    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(20), &mut dropping)
            .await
            .is_err()
    );
    registry.fence("source receipt remains unknown: close and reopen".into());
    assert!(
        tokio::time::timeout(std::time::Duration::from_secs(2), dropping)
            .await
            .unwrap()
            .unwrap()
            .is_err()
    );
    assert_unchanged(&catalog, &def);
    assert_eq!(storage.count(Namespace::Meta).await.unwrap(), 0);
    drop(held);
    assert!(catalog.admit_ddl(&registry).await.is_err());
}
