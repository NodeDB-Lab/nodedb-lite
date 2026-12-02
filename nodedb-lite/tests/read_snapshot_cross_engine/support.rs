// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use nodedb_array::schema::ArraySchemaBuilder;
use nodedb_array::schema::attr_spec::{AttrSpec, AttrType};
use nodedb_array::schema::dim_spec::{DimSpec, DimType};
use nodedb_array::types::domain::{Domain, DomainBound};
use nodedb_client::NodeDb;
use nodedb_lite::{LiteConfig, NodeDbLite, PagedbStorageMem, SnapshotLimits, StorageEngine};
use nodedb_types::document::Document;
use nodedb_types::geometry::{Geometry, SridGeometry};
use nodedb_types::id::NodeId;
use nodedb_types::result::QueryResult;
use nodedb_types::value::Value;

pub fn test_config(snapshot_limits: SnapshotLimits) -> LiteConfig {
    LiteConfig {
        auto_flush_ms: 0,
        auto_compact_ms: 0,
        sync_enabled: false,
        snapshot_limits,
        ..LiteConfig::default()
    }
}

pub async fn open_mem() -> Arc<NodeDbLite<PagedbStorageMem>> {
    let storage = PagedbStorageMem::open_in_memory()
        .await
        .expect("in-memory storage");
    NodeDbLite::open_with_config(storage, test_config(SnapshotLimits::default()))
        .await
        .expect("open db")
}

pub async fn sql<S: StorageEngine>(db: &NodeDbLite<S>, query: &str) -> QueryResult {
    db.execute_sql(query, &[])
        .await
        .unwrap_or_else(|e| panic!("{query}: {e}"))
}

pub fn node(id: &str) -> NodeId {
    NodeId::try_new(id).expect("valid node id")
}

pub fn doc_with(id: &str, key: &str, value: Value) -> Document {
    let mut doc = Document::new(id);
    doc.set(key, value);
    doc
}

pub fn place_doc(id: &str, lng: f64, lat: f64) -> (Document, SridGeometry) {
    let geom = SridGeometry::wgs84(Geometry::point(lng, lat));
    (doc_with(id, "loc", Value::Geometry(geom.clone())), geom)
}

pub fn array_schema(name: &str) -> nodedb_array::schema::ArraySchema {
    ArraySchemaBuilder::new(name)
        .dim(DimSpec::new(
            "x",
            DimType::Int64,
            Domain::new(DomainBound::Int64(0), DomainBound::Int64(63)),
        ))
        .attr(AttrSpec::new("v", AttrType::Int64, true))
        .tile_extents(vec![8])
        .build()
        .expect("array schema")
}
