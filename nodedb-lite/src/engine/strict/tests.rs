//! Tests for the strict document engine.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use nodedb_types::Namespace;
use nodedb_types::columnar::{ColumnDef, ColumnType};
use nodedb_types::value::Value;

use crate::engine::fts::ordinal_admission::OrdinalAdmission;
use crate::error::LiteError;
use crate::storage::engine::{StorageEngine, WriteOp};

use super::engine::StrictEngine;

/// In-memory storage for tests.
struct MemStorage {
    data: tokio::sync::Mutex<BTreeMap<Vec<u8>, Vec<u8>>>,
}

impl MemStorage {
    fn new() -> Self {
        Self {
            data: tokio::sync::Mutex::new(BTreeMap::new()),
        }
    }

    fn make_key(ns: Namespace, key: &[u8]) -> Vec<u8> {
        let mut k = Vec::with_capacity(1 + key.len());
        k.push(ns as u8);
        k.extend_from_slice(key);
        k
    }
}

#[async_trait::async_trait]
impl StorageEngine for MemStorage {
    async fn get(&self, ns: Namespace, key: &[u8]) -> Result<Option<Vec<u8>>, LiteError> {
        let data = self.data.lock().await;
        Ok(data.get(&Self::make_key(ns, key)).cloned())
    }

    async fn put(&self, ns: Namespace, key: &[u8], value: &[u8]) -> Result<(), LiteError> {
        let mut data = self.data.lock().await;
        data.insert(Self::make_key(ns, key), value.to_vec());
        Ok(())
    }

    async fn delete(&self, ns: Namespace, key: &[u8]) -> Result<(), LiteError> {
        let mut data = self.data.lock().await;
        data.remove(&Self::make_key(ns, key));
        Ok(())
    }

    async fn scan_prefix_from_budgeted(
        &self,
        ns: Namespace,
        prefix: &[u8],
        after_key: Option<&[u8]>,
        max_records: usize,
        max_bytes: usize,
    ) -> Result<crate::storage::engine::PrefixScan, LiteError> {
        use crate::storage::engine::{
            PrefixScan, PrefixScanLimit, check_prefix_cursor, prefix_scan_budget_error,
        };

        if max_records == 0 {
            return Ok(PrefixScan::default());
        }
        check_prefix_cursor(prefix, after_key)?;
        let data = self.data.lock().await;
        let start = Self::make_key(ns, after_key.unwrap_or(prefix));
        let mut result = PrefixScan::default();
        let mut bytes = 0usize;
        for (stored_key, value) in data.range(start..) {
            if stored_key.first().copied() != Some(ns as u8) {
                break;
            }
            let key = &stored_key[1..];
            if !key.starts_with(prefix) {
                break;
            }
            if after_key.is_some_and(|after| key <= after) {
                continue;
            }
            if result.entries.len() == max_records {
                result.limit = Some(PrefixScanLimit::Records);
                break;
            }
            let next_bytes = key
                .len()
                .checked_add(value.len())
                .and_then(|size| bytes.checked_add(size));
            let Some(next_bytes) = next_bytes.filter(|size| *size <= max_bytes) else {
                if result.entries.is_empty() {
                    return Err(prefix_scan_budget_error(prefix, after_key, max_bytes));
                }
                result.limit = Some(PrefixScanLimit::Bytes);
                break;
            };
            bytes = next_bytes;
            result.entries.push((key.to_vec(), value.clone()));
        }
        Ok(result)
    }

    async fn scan_prefix(
        &self,
        ns: Namespace,
        prefix: &[u8],
    ) -> Result<Vec<crate::storage::engine::KvPair>, LiteError> {
        let data = self.data.lock().await;
        let ns_byte = ns as u8;
        let mut full_prefix = vec![ns_byte];
        full_prefix.extend_from_slice(prefix);

        let mut results: Vec<crate::storage::engine::KvPair> = data
            .iter()
            .filter(|(k, _)| k.starts_with(&full_prefix))
            .map(|(k, v)| (k[1..].to_vec(), v.clone()))
            .collect();
        results.sort_by(|(a, _), (b, _)| a.cmp(b));
        Ok(results)
    }

    async fn batch_write(&self, ops: &[WriteOp]) -> Result<(), LiteError> {
        let mut data = self.data.lock().await;
        for op in ops {
            match op {
                WriteOp::Put { ns, key, value } => {
                    data.insert(Self::make_key(*ns, key), value.clone());
                }
                WriteOp::Delete { ns, key } => {
                    data.remove(&Self::make_key(*ns, key));
                }
            }
        }
        Ok(())
    }

    async fn count(&self, ns: Namespace) -> Result<u64, LiteError> {
        let data = self.data.lock().await;
        let ns_byte = ns as u8;
        Ok(data.keys().filter(|k| k[0] == ns_byte).count() as u64)
    }

    async fn scan_range(
        &self,
        ns: Namespace,
        start: &[u8],
        limit: usize,
    ) -> Result<Vec<crate::storage::engine::KvPair>, LiteError> {
        let data = self.data.lock().await;
        let ns_byte = ns as u8;
        let start_key = Self::make_key(ns, start);
        let mut results: Vec<crate::storage::engine::KvPair> = data
            .iter()
            .filter(|(k, _)| k[0] == ns_byte && k.as_slice() >= start_key.as_slice())
            .map(|(k, v)| (k[1..].to_vec(), v.clone()))
            .collect();
        results.sort_by(|(a, _), (b, _)| a.cmp(b));
        results.truncate(limit);
        Ok(results)
    }

    async fn scan_keys_range(
        &self,
        ns: Namespace,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
        limit: usize,
    ) -> Result<Vec<Vec<u8>>, LiteError> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let data = self.data.lock().await;
        let mut keys = std::collections::BTreeSet::new();
        for stored_key in data.keys() {
            let Some((&namespace, key)) = stored_key.split_first() else {
                continue;
            };
            if namespace != ns as u8
                || start.is_some_and(|start| key < start)
                || end.is_some_and(|end| key >= end)
            {
                continue;
            }
            keys.insert(key);
            if keys.len() > limit {
                keys.pop_last();
            }
        }
        Ok(keys.into_iter().map(<[u8]>::to_vec).collect())
    }

    async fn scan_range_bounded(
        &self,
        ns: Namespace,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
        limit: Option<usize>,
    ) -> Result<Vec<crate::storage::engine::KvPair>, LiteError> {
        let data = self.data.lock().await;
        let ns_byte = ns as u8;
        let start_key = start
            .map(|s| Self::make_key(ns, s))
            .unwrap_or_else(|| vec![ns_byte]);
        let end_key = end
            .map(|e| Self::make_key(ns, e))
            .unwrap_or_else(|| vec![ns_byte + 1]);
        let mut results: Vec<crate::storage::engine::KvPair> = data
            .iter()
            .filter(|(k, _)| {
                k[0] == ns_byte
                    && k.as_slice() >= start_key.as_slice()
                    && k.as_slice() < end_key.as_slice()
            })
            .map(|(k, v)| (k[1..].to_vec(), v.clone()))
            .collect();
        results.sort_by(|(a, _), (b, _)| a.cmp(b));
        if let Some(lim) = limit {
            results.truncate(lim);
        }
        Ok(results)
    }
}

fn crm_schema() -> nodedb_types::columnar::StrictSchema {
    nodedb_types::columnar::StrictSchema::new(vec![
        ColumnDef::required("id", ColumnType::Int64).with_primary_key(),
        ColumnDef::required("name", ColumnType::String),
        ColumnDef::nullable("email", ColumnType::String),
        ColumnDef::required(
            "balance",
            ColumnType::Decimal(Some(
                nodedb_types::columnar::DecimalTypmod::new(18, 4).expect("valid typmod"),
            )),
        ),
        ColumnDef::nullable("active", ColumnType::Bool),
    ])
    .expect("valid schema")
}

/// An engine without a pinned reader captures an unnumbered cut and reads the latest state.
#[tokio::test]
async fn default_snapshot_read_is_unnumbered_and_reads_latest_state() {
    use crate::storage::publish_hook::UNNUMBERED_COMMIT;
    use crate::storage::snapshot::SnapshotCore;

    let snapshots = Arc::new(SnapshotCore::starting_at(4));
    let storage = MemStorage::new();
    storage.put(Namespace::Meta, b"k", b"v1").await.unwrap();
    let pin = storage.begin_snapshot_read(&snapshots).await.unwrap();
    assert_eq!(pin.commit(), UNNUMBERED_COMMIT);
    assert_eq!(pin.cut().ordinal, 4);
    assert_eq!(
        snapshots.open_pins(),
        1,
        "the default capture registers its pin"
    );
    storage.put(Namespace::Meta, b"k", b"v2").await.unwrap();
    assert_eq!(
        storage.get_in(&pin, Namespace::Meta, b"k").await.unwrap(),
        Some(b"v2".to_vec())
    );

    let pagedb = crate::storage::pagedb_storage::PagedbStorageMem::open_in_memory()
        .await
        .unwrap();
    let foreign = pagedb.begin_snapshot_read(&snapshots).await.unwrap();
    assert!(matches!(
        storage.get_in(&foreign, Namespace::Meta, b"k").await,
        Err(LiteError::BadRequest { .. })
    ));
    drop(pin);
    drop(foreign);
    assert_eq!(snapshots.open_pins(), 0, "a dropped pin deregisters");
}

#[tokio::test]
async fn create_collection_and_insert() {
    let storage = Arc::new(MemStorage::new());
    let engine = StrictEngine::new(Arc::clone(&storage));

    engine
        .create_collection("customers", crm_schema())
        .await
        .expect("create failed");

    assert!(engine.schema("customers").is_some());
    assert_eq!(engine.collection_names().len(), 1);

    // Insert a row.
    engine
        .insert(
            OrdinalAdmission::for_tests(),
            "customers",
            &[
                Value::Integer(1),
                Value::String("Alice".into()),
                Value::String("alice@co.com".into()),
                Value::Decimal(rust_decimal::Decimal::new(5000, 2)),
                Value::Bool(true),
            ],
        )
        .await
        .expect("insert failed");

    // Verify count.
    assert_eq!(engine.count("customers").await.expect("count"), 1);
}

#[tokio::test]
async fn get_by_pk() {
    let storage = Arc::new(MemStorage::new());
    let engine = StrictEngine::new(Arc::clone(&storage));
    engine
        .create_collection("customers", crm_schema())
        .await
        .expect("create");

    engine
        .insert(
            OrdinalAdmission::for_tests(),
            "customers",
            &[
                Value::Integer(42),
                Value::String("Bob".into()),
                Value::Null,
                Value::Decimal(rust_decimal::Decimal::ZERO),
                Value::Null,
            ],
        )
        .await
        .expect("insert");

    let row = engine
        .get("customers", &Value::Integer(42))
        .await
        .expect("get")
        .expect("row should exist");

    assert_eq!(row[0], Value::Integer(42));
    assert_eq!(row[1], Value::String("Bob".into()));
    assert_eq!(row[2], Value::Null);
}

#[tokio::test]
async fn get_projected() {
    let storage = Arc::new(MemStorage::new());
    let engine = StrictEngine::new(Arc::clone(&storage));
    engine
        .create_collection("customers", crm_schema())
        .await
        .expect("create");

    engine
        .insert(
            OrdinalAdmission::for_tests(),
            "customers",
            &[
                Value::Integer(1),
                Value::String("Charlie".into()),
                Value::String("c@co.com".into()),
                Value::Decimal(rust_decimal::Decimal::new(100, 0)),
                Value::Bool(false),
            ],
        )
        .await
        .expect("insert");

    // Only fetch name and balance.
    let row = engine
        .get_projected("customers", &Value::Integer(1), &["name", "balance"])
        .await
        .expect("get_projected")
        .expect("row");

    assert_eq!(row.len(), 2);
    assert_eq!(row[0], Value::String("Charlie".into()));
    assert_eq!(row[1], Value::Decimal(rust_decimal::Decimal::new(100, 0)));
}

#[tokio::test]
async fn update_row() {
    let storage = Arc::new(MemStorage::new());
    let engine = StrictEngine::new(Arc::clone(&storage));
    engine
        .create_collection("customers", crm_schema())
        .await
        .expect("create");

    engine
        .insert(
            OrdinalAdmission::for_tests(),
            "customers",
            &[
                Value::Integer(1),
                Value::String("Dana".into()),
                Value::Null,
                Value::Decimal(rust_decimal::Decimal::new(500, 0)),
                Value::Bool(true),
            ],
        )
        .await
        .expect("insert");

    // Update balance.
    let mut updates = HashMap::new();
    updates.insert(
        "balance".into(),
        Value::Decimal(rust_decimal::Decimal::new(600, 0)),
    );
    let updated = engine
        .update(
            OrdinalAdmission::for_tests(),
            "customers",
            &Value::Integer(1),
            &updates,
        )
        .await
        .expect("update");
    assert!(updated);

    // Verify.
    let row = engine
        .get("customers", &Value::Integer(1))
        .await
        .expect("get")
        .expect("row");
    assert_eq!(row[3], Value::Decimal(rust_decimal::Decimal::new(600, 0)));
    // Other fields unchanged.
    assert_eq!(row[1], Value::String("Dana".into()));
}

#[tokio::test]
async fn delete_row() {
    let storage = Arc::new(MemStorage::new());
    let engine = StrictEngine::new(Arc::clone(&storage));
    engine
        .create_collection("customers", crm_schema())
        .await
        .expect("create");

    engine
        .insert(
            OrdinalAdmission::for_tests(),
            "customers",
            &[
                Value::Integer(1),
                Value::String("Eve".into()),
                Value::Null,
                Value::Decimal(rust_decimal::Decimal::ZERO),
                Value::Null,
            ],
        )
        .await
        .expect("insert");

    assert!(
        engine
            .delete(
                OrdinalAdmission::for_tests(),
                "customers",
                &Value::Integer(1)
            )
            .await
            .expect("delete")
    );
    assert!(
        !engine
            .delete(
                OrdinalAdmission::for_tests(),
                "customers",
                &Value::Integer(1)
            )
            .await
            .expect("delete again")
    );
    assert!(
        engine
            .get("customers", &Value::Integer(1))
            .await
            .expect("get")
            .is_none()
    );
}

#[tokio::test]
async fn duplicate_pk_rejected() {
    let storage = Arc::new(MemStorage::new());
    let engine = StrictEngine::new(Arc::clone(&storage));
    engine
        .create_collection("customers", crm_schema())
        .await
        .expect("create");

    let row = vec![
        Value::Integer(1),
        Value::String("X".into()),
        Value::Null,
        Value::Decimal(rust_decimal::Decimal::ZERO),
        Value::Null,
    ];

    engine
        .insert(OrdinalAdmission::for_tests(), "customers", &row)
        .await
        .expect("first insert");
    let err = engine
        .insert(OrdinalAdmission::for_tests(), "customers", &row)
        .await;
    assert!(err.is_err());
}

#[tokio::test]
async fn scan_and_count() {
    let storage = Arc::new(MemStorage::new());
    let engine = StrictEngine::new(Arc::clone(&storage));
    engine
        .create_collection("customers", crm_schema())
        .await
        .expect("create");

    for i in 0..5 {
        engine
            .insert(
                OrdinalAdmission::for_tests(),
                "customers",
                &[
                    Value::Integer(i),
                    Value::String(format!("user_{i}")),
                    Value::Null,
                    Value::Decimal(rust_decimal::Decimal::from(i)),
                    Value::Null,
                ],
            )
            .await
            .expect("insert");
    }

    assert_eq!(engine.count("customers").await.expect("count"), 5);

    let raw = engine.scan_raw("customers").await.expect("scan_raw");
    assert_eq!(raw.len(), 5);
}

#[tokio::test]
async fn restore_from_storage() {
    let storage = Arc::new(MemStorage::new());

    // Create and populate.
    {
        let engine = StrictEngine::new(Arc::clone(&storage));
        engine
            .create_collection("customers", crm_schema())
            .await
            .expect("create");
        engine
            .insert(
                OrdinalAdmission::for_tests(),
                "customers",
                &[
                    Value::Integer(1),
                    Value::String("Alice".into()),
                    Value::Null,
                    Value::Decimal(rust_decimal::Decimal::ZERO),
                    Value::Null,
                ],
            )
            .await
            .expect("insert");
    }

    // Restore from storage (simulating restart).
    let engine = StrictEngine::restore(Arc::clone(&storage))
        .await
        .expect("restore");

    assert!(engine.schema("customers").is_some());
    let row = engine
        .get("customers", &Value::Integer(1))
        .await
        .expect("get")
        .expect("row");
    assert_eq!(row[0], Value::Integer(1));
    assert_eq!(row[1], Value::String("Alice".into()));
}

#[tokio::test]
async fn batch_insert() {
    let storage = Arc::new(MemStorage::new());
    let engine = StrictEngine::new(Arc::clone(&storage));
    engine
        .create_collection("customers", crm_schema())
        .await
        .expect("create");

    let rows: Vec<Vec<Value>> = (0..10)
        .map(|i| {
            vec![
                Value::Integer(i),
                Value::String(format!("batch_{i}")),
                Value::Null,
                Value::Decimal(rust_decimal::Decimal::from(i)),
                Value::Null,
            ]
        })
        .collect();

    engine
        .insert_batch(OrdinalAdmission::for_tests(), "customers", &rows)
        .await
        .expect("batch_insert");

    assert_eq!(engine.count("customers").await.expect("count"), 10);
}

/// The history entries of `collection`: each key's primary-key suffix and
/// whether the entry is a birth entry of a current row.
async fn history_entries(storage: &MemStorage, collection: &str) -> Vec<(Vec<u8>, bool)> {
    let prefix = super::key::collection_prefix(collection);
    let mut entries: Vec<(Vec<u8>, bool)> = storage
        .scan_prefix(Namespace::StrictHistory, &prefix)
        .await
        .expect("scan history")
        .into_iter()
        .map(|(key, value)| {
            // Key: `{collection}:{system_from_8be}:{pk}`. Value ends in an
            // 8-byte `system_to`.
            let pk = key[prefix.len() + 9..].to_vec();
            let trailer: [u8; 8] = value[value.len() - 8..].try_into().expect("trailer");
            (pk, u64::from_be_bytes(trailer) == i64::MAX as u64)
        })
        .collect();
    entries.sort();
    entries
}

/// A batch insert into a bitemporal collection writes the birth entry of
/// each row, as one insert per row does.
#[tokio::test]
async fn batch_insert_writes_birth_history_on_a_bitemporal_collection() {
    let schema = || {
        nodedb_types::columnar::StrictSchema::new_bitemporal(vec![
            ColumnDef::required("id", ColumnType::Int64).with_primary_key(),
            ColumnDef::nullable("name", ColumnType::String),
        ])
        .expect("valid schema")
    };
    let row = |id: i64| {
        vec![
            Value::Integer(0),
            Value::Integer(0),
            Value::Integer(i64::MAX),
            Value::Integer(id),
            Value::String(format!("n{id}")),
        ]
    };
    let rows: Vec<Vec<Value>> = (1..=3).map(row).collect();

    let single = Arc::new(MemStorage::new());
    let engine = StrictEngine::new(Arc::clone(&single));
    engine
        .create_collection("h", schema())
        .await
        .expect("create");
    for values in &rows {
        engine
            .insert(OrdinalAdmission::for_tests(), "h", values)
            .await
            .expect("insert");
    }

    let batched = Arc::new(MemStorage::new());
    let engine = StrictEngine::new(Arc::clone(&batched));
    engine
        .create_collection("h", schema())
        .await
        .expect("create");
    engine
        .insert_batch(OrdinalAdmission::for_tests(), "h", &rows)
        .await
        .expect("batch insert");

    let expected = history_entries(&single, "h").await;
    assert_eq!(expected.len(), 3);
    assert!(expected.iter().all(|(_, birth)| *birth));
    assert_eq!(history_entries(&batched, "h").await, expected);
}

#[tokio::test]
async fn drop_collection() {
    let storage = Arc::new(MemStorage::new());
    let engine = StrictEngine::new(Arc::clone(&storage));
    engine
        .create_collection("customers", crm_schema())
        .await
        .expect("create");

    engine
        .insert(
            OrdinalAdmission::for_tests(),
            "customers",
            &[
                Value::Integer(1),
                Value::String("X".into()),
                Value::Null,
                Value::Decimal(rust_decimal::Decimal::ZERO),
                Value::Null,
            ],
        )
        .await
        .expect("insert");

    engine.drop_collection("customers").await.expect("drop");

    assert!(engine.schema("customers").is_none());
    assert!(engine.collection_names().is_empty());
}

#[tokio::test]
async fn alter_add_column() {
    let storage = Arc::new(MemStorage::new());
    let engine = StrictEngine::new(Arc::clone(&storage));
    engine
        .create_collection("customers", crm_schema())
        .await
        .expect("create");

    // Insert a row with the original 5-column schema.
    engine
        .insert(
            OrdinalAdmission::for_tests(),
            "customers",
            &[
                Value::Integer(1),
                Value::String("Alice".into()),
                Value::Null,
                Value::Decimal(rust_decimal::Decimal::ZERO),
                Value::Null,
            ],
        )
        .await
        .expect("insert");

    // ALTER ADD COLUMN — nullable column, no default.
    engine
        .alter_add_column(
            "customers",
            ColumnDef::nullable("phone", ColumnType::String),
        )
        .await
        .expect("alter");

    // Schema should now have 6 columns, version 2.
    let schema = engine.schema("customers").expect("schema exists");
    assert_eq!(schema.columns.len(), 6);
    assert_eq!(schema.version, 2);
    assert_eq!(schema.columns[5].name, "phone");

    // Old row should still be readable (version 1 tuple, 5 columns).
    // The new column returns Null for old tuples.
    let row = engine
        .get("customers", &Value::Integer(1))
        .await
        .expect("get")
        .expect("row");
    assert_eq!(row.len(), 6); // 5 original + 1 new (Null).
    assert_eq!(row[5], Value::Null); // New column is Null for old tuples.
}

#[tokio::test]
async fn alter_add_non_nullable_without_default_rejected() {
    let storage = Arc::new(MemStorage::new());
    let engine = StrictEngine::new(Arc::clone(&storage));
    engine
        .create_collection("customers", crm_schema())
        .await
        .expect("create");

    let err = engine
        .alter_add_column(
            "customers",
            ColumnDef::required("phone", ColumnType::String),
        )
        .await;
    assert!(err.is_err()); // Non-nullable without default rejected.
}

#[tokio::test]
async fn alter_add_duplicate_column_rejected() {
    let storage = Arc::new(MemStorage::new());
    let engine = StrictEngine::new(Arc::clone(&storage));
    engine
        .create_collection("customers", crm_schema())
        .await
        .expect("create");

    let err = engine
        .alter_add_column("customers", ColumnDef::nullable("name", ColumnType::String))
        .await;
    assert!(err.is_err()); // Duplicate column name.
}
