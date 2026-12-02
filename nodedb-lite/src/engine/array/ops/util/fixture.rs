// SPDX-License-Identifier: Apache-2.0

//! Test fixture for the array op handlers: one 1-dim `INT64` array per
//! name, with each write flushed to its own segment.

use std::sync::Arc;

use nodedb_array::schema::{ArraySchema, ArraySchemaBuilder, AttrSpec, AttrType, DimSpec, DimType};
use nodedb_array::types::cell_value::value::CellValue;
use nodedb_array::types::coord::value::CoordValue;
use nodedb_array::types::domain::{Domain, DomainBound};

use crate::engine::array::engine::{ArrayEngineState, CellWrite};
use crate::engine::array::read::ReadAt;
use crate::storage::pagedb_storage::PagedbStorageMem;

pub type State = Arc<tokio::sync::Mutex<ArrayEngineState>>;

/// `x INT64 [0..15]`, attr `v INT64`, tiles of 4.
pub fn schema(name: &str) -> ArraySchema {
    ArraySchemaBuilder::new(name)
        .dim(DimSpec::new(
            "x",
            DimType::Int64,
            Domain::new(DomainBound::Int64(0), DomainBound::Int64(15)),
        ))
        .attr(AttrSpec::new("v", AttrType::Int64, true))
        .tile_extents(vec![4])
        .build()
        .expect("schema")
}

/// An engine holding one empty array per name of `names`.
pub async fn open(names: &[&str]) -> (State, Arc<PagedbStorageMem>) {
    let storage = Arc::new(PagedbStorageMem::open_in_memory().await.expect("storage"));
    let mut state = ArrayEngineState::open(&storage).await.expect("engine");
    for name in names {
        state
            .create_array(&storage, name, schema(name), None, None)
            .await
            .expect("create");
    }
    (Arc::new(tokio::sync::Mutex::new(state)), storage)
}

/// Write `v` at `x` at system time `system_ms`, then flush.
pub async fn put(
    state: &State,
    storage: &Arc<PagedbStorageMem>,
    name: &str,
    x: i64,
    v: i64,
    system_ms: i64,
) {
    let mut guard = state.lock().await;
    guard
        .put_cell(
            storage,
            name,
            CellWrite {
                coord: vec![CoordValue::Int64(x)],
                attrs: vec![CellValue::Int64(v)],
                system_from_ms: system_ms,
                valid_from_ms: system_ms,
                valid_until_ms: nodedb_types::OPEN_UPPER,
            },
        )
        .await
        .expect("put");
    guard.flush(storage, name).await.expect("flush");
}

/// Tombstone `x` at system time `system_ms`, then flush.
pub async fn delete(
    state: &State,
    storage: &Arc<PagedbStorageMem>,
    name: &str,
    x: i64,
    system_ms: i64,
) {
    let mut guard = state.lock().await;
    guard
        .delete_cell(name, vec![CoordValue::Int64(x)], system_ms)
        .expect("delete");
    guard.flush(storage, name).await.expect("flush");
}

/// A live read, or an `AS OF SYSTEM TIME` read at `as_of`.
pub fn at(as_of: Option<i64>) -> ReadAt {
    ReadAt {
        system_as_of: as_of.unwrap_or(i64::MAX),
        valid_at_ms: None,
        temporal: as_of.is_some(),
    }
}
