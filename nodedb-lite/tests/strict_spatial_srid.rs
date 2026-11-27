// SPDX-License-Identifier: Apache-2.0

//! A strict row with a geometry is stored only with its R-tree entry. A
//! concurrent spatial write in another SRID can refuse the row or be
//! refused, never leave the row stored and unindexed.

use std::sync::Arc;

use async_trait::async_trait;
use nodedb_lite::storage::engine::KvPair;
use nodedb_lite::{LiteError, NodeDbLite, PagedbStorageMem, StorageEngine, WriteOp};
use nodedb_types::columnar::{ColumnDef, ColumnType, StrictSchema};
use nodedb_types::geometry::{Geometry, Srid, SridGeometry};
use nodedb_types::value::Value;
use nodedb_types::{BoundingBox, Namespace};
use tokio::sync::Notify;

/// In-memory storage that yields inside every strict row batch, after it
/// signals `strict_write`. Another task then runs while a strict insert
/// awaits its row write.
struct YieldingStorage {
    inner: PagedbStorageMem,
    strict_write: Notify,
}

#[async_trait]
impl StorageEngine for YieldingStorage {
    async fn get(&self, ns: Namespace, key: &[u8]) -> Result<Option<Vec<u8>>, LiteError> {
        self.inner.get(ns, key).await
    }
    async fn put(&self, ns: Namespace, key: &[u8], value: &[u8]) -> Result<(), LiteError> {
        self.inner.put(ns, key, value).await
    }
    async fn delete(&self, ns: Namespace, key: &[u8]) -> Result<(), LiteError> {
        self.inner.delete(ns, key).await
    }
    async fn scan_prefix_from_budgeted(
        &self,
        ns: Namespace,
        prefix: &[u8],
        after_key: Option<&[u8]>,
        max_records: usize,
        max_bytes: usize,
    ) -> Result<nodedb_lite::storage::engine::PrefixScan, LiteError> {
        self.inner
            .scan_prefix_from_budgeted(ns, prefix, after_key, max_records, max_bytes)
            .await
    }

    async fn scan_prefix(&self, ns: Namespace, prefix: &[u8]) -> Result<Vec<KvPair>, LiteError> {
        self.inner.scan_prefix(ns, prefix).await
    }
    async fn scan_range(
        &self,
        ns: Namespace,
        start: &[u8],
        limit: usize,
    ) -> Result<Vec<KvPair>, LiteError> {
        self.inner.scan_range(ns, start, limit).await
    }
    async fn scan_keys_range(
        &self,
        ns: Namespace,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
        limit: usize,
    ) -> Result<Vec<Vec<u8>>, LiteError> {
        self.inner.scan_keys_range(ns, start, end, limit).await
    }

    async fn scan_range_bounded(
        &self,
        ns: Namespace,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
        limit: Option<usize>,
    ) -> Result<Vec<KvPair>, LiteError> {
        self.inner.scan_range_bounded(ns, start, end, limit).await
    }
    async fn batch_write(&self, ops: &[WriteOp]) -> Result<(), LiteError> {
        let strict_rows = ops.iter().any(|op| match op {
            WriteOp::Put { ns, .. } | WriteOp::Delete { ns, .. } => *ns == Namespace::Strict,
        });
        if strict_rows {
            self.strict_write.notify_one();
            tokio::task::yield_now().await;
        }
        self.inner.batch_write(ops).await
    }
    async fn count(&self, ns: Namespace) -> Result<u64, LiteError> {
        self.inner.count(ns).await
    }
}

async fn open() -> Arc<NodeDbLite<YieldingStorage>> {
    let storage = YieldingStorage {
        inner: PagedbStorageMem::open_in_memory().await.unwrap(),
        strict_write: Notify::new(),
    };
    let db = NodeDbLite::open(storage).await.unwrap();
    let schema = StrictSchema::new(vec![
        ColumnDef::required("id", ColumnType::Int64).with_primary_key(),
        ColumnDef::nullable("geom", ColumnType::Geometry),
    ])
    .unwrap();
    db.strict_engine()
        .create_collection("places", schema)
        .await
        .unwrap();
    db
}

/// A WGS 84 strict insert races a UTM spatial insert into the same field.
/// The UTM write runs while the strict row write awaits. Whichever wins,
/// the stored row and its R-tree entry agree.
#[tokio::test(flavor = "current_thread")]
async fn a_concurrent_srid_change_never_strands_a_stored_row() {
    let db = open().await;
    let row = vec![
        Value::Integer(1),
        Value::Geometry(SridGeometry::wgs84(Geometry::point(10.0, 20.0))),
    ];
    let utm = SridGeometry::new(
        Srid::new(32650).expect("valid code"),
        Geometry::point(500_000.0, 4_000_000.0),
    );

    let (inserted, other) = tokio::join!(db.strict_insert("places", &row), async {
        db.storage().strict_write.notified().await;
        db.spatial_insert("places", "geom", "other", &utm).await
    });

    let stored = db
        .strict_engine()
        .get("places", &Value::Integer(1))
        .await
        .unwrap()
        .is_some();
    let indexed = !db
        .spatial_search_bbox("places", "geom", &BoundingBox::new(9.0, 19.0, 11.0, 21.0))
        .is_empty();
    assert_eq!(
        stored, indexed,
        "the stored row and its entry agree: {inserted:?} {other:?}"
    );
    assert_eq!(stored, inserted.is_ok(), "{inserted:?}");
    assert!(
        inserted.is_ok() != other.is_ok(),
        "one SRID wins the field: {inserted:?} {other:?}"
    );
}
