// SPDX-License-Identifier: Apache-2.0

//! SQL-visitor lowering for Array `SqlPlan` variants.
//!
//! - `schema`     — type mappers (AST → engine types), schema builder, catalog
//!   lookups (`load_schema`, `load_audit_retain`), `LITE_TENANT` constant.
//! - `georef`     — georef and attr metadata conversions and their `ALTER`.
//! - `region`     — slice boxes and polygon zones.
//! - `coerce`     — coord / attr literal coercion + reducer / binary-op mappers.
//! - `ddl`        — `CreateArray`, `DropArray`, `AlterArray`.
//! - `dml`        — `InsertArray`, `DeleteArray`.
//! - `query`      — `ArraySlice`, `ArrayAgg`, `ArrayElementwise`.
//! - `maintenance`— `ArrayFlush`, `ArrayCompact`.

mod coerce;
mod ddl;
mod dml;
mod georef;
mod maintenance;
mod query;
mod region;
mod schema;

#[cfg(test)]
mod testing;

pub(super) use ddl::{lower_alter_array, lower_create_array, lower_drop_array};
pub(super) use dml::{lower_delete_array, lower_insert_array};
pub(super) use maintenance::{lower_array_compact, lower_array_flush};
pub(super) use query::{
    ElementwiseCall, lower_array_agg, lower_array_elementwise, lower_array_slice,
};
