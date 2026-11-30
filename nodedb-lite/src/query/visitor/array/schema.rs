// SPDX-License-Identifier: Apache-2.0

//! Type mappers (SQL AST → array-engine types), schema builder, and array-state
//! catalog lookups. The `LITE_TENANT` constant lives here because every array
//! op in Lite runs against the single-tenant ID space.

use nodedb_array::schema::{
    ArraySchema, ArraySchemaBuilder, AttrSpec, AttrType as EngineAttrType, CellOrder, DimSpec,
    DimType as EngineDimType, TileOrder,
};
use nodedb_array::types::domain::{Domain, DomainBound};
use nodedb_crs::CrsContext;
use nodedb_sql::temporal::{TemporalScope, ValidTime};
use nodedb_sql::types_array::{
    ArrayAttrAst, ArrayAttrType, ArrayCellOrderAst, ArrayDimAst, ArrayDimType, ArrayDomainBound,
    ArrayGeorefAst, ArrayTileOrderAst,
};
use nodedb_types::{SystemTimeScope, TenantId};

use crate::engine::array::errors::array_error;
use crate::error::LiteError;
use crate::query::engine::LiteQueryEngine;
use crate::storage::engine::StorageEngine;

use super::georef::{georef_from_ast, meta_from_ast};

/// Lite is single-tenant; all `ArrayId` allocations use tenant 0.
pub(super) const LITE_TENANT: TenantId = TenantId::new(0);

pub(super) fn map_dim_type(t: ArrayDimType) -> EngineDimType {
    match t {
        ArrayDimType::Int64 => EngineDimType::Int64,
        ArrayDimType::Float64 => EngineDimType::Float64,
        ArrayDimType::TimestampMs => EngineDimType::TimestampMs,
        ArrayDimType::String => EngineDimType::String,
    }
}

pub(super) fn map_attr_type(t: ArrayAttrType) -> EngineAttrType {
    match t {
        ArrayAttrType::Int64 => EngineAttrType::Int64,
        ArrayAttrType::Float64 => EngineAttrType::Float64,
        ArrayAttrType::String => EngineAttrType::String,
        ArrayAttrType::Bytes => EngineAttrType::Bytes,
        ArrayAttrType::UInt8 => EngineAttrType::UInt8,
        ArrayAttrType::Int16 => EngineAttrType::Int16,
        ArrayAttrType::UInt16 => EngineAttrType::UInt16,
        ArrayAttrType::Int32 => EngineAttrType::Int32,
        ArrayAttrType::UInt32 => EngineAttrType::UInt32,
        ArrayAttrType::Float32 => EngineAttrType::Float32,
        ArrayAttrType::Int8 => EngineAttrType::Int8,
    }
}

fn map_cell_order(o: ArrayCellOrderAst) -> CellOrder {
    match o {
        ArrayCellOrderAst::RowMajor => CellOrder::RowMajor,
        ArrayCellOrderAst::ColMajor => CellOrder::ColMajor,
        ArrayCellOrderAst::Hilbert => CellOrder::Hilbert,
        ArrayCellOrderAst::ZOrder => CellOrder::ZOrder,
    }
}

fn map_tile_order(o: ArrayTileOrderAst) -> TileOrder {
    match o {
        ArrayTileOrderAst::RowMajor => TileOrder::RowMajor,
        ArrayTileOrderAst::ColMajor => TileOrder::ColMajor,
        ArrayTileOrderAst::Hilbert => TileOrder::Hilbert,
        ArrayTileOrderAst::ZOrder => TileOrder::ZOrder,
    }
}

fn bound_to_engine(b: &ArrayDomainBound) -> DomainBound {
    match b {
        ArrayDomainBound::Int64(v) => DomainBound::Int64(*v),
        ArrayDomainBound::Float64(v) => DomainBound::Float64(*v),
        ArrayDomainBound::TimestampMs(v) => DomainBound::TimestampMs(*v),
        ArrayDomainBound::String(v) => DomainBound::String(v.clone()),
    }
}

/// The SQL parts of an array schema.
pub(super) struct SchemaParts<'a> {
    pub name: &'a str,
    pub dims: &'a [ArrayDimAst],
    pub attrs: &'a [ArrayAttrAst],
    pub tile_extents: &'a [i64],
    pub cell_order: ArrayCellOrderAst,
    pub tile_order: ArrayTileOrderAst,
    pub georef: Option<&'a ArrayGeorefAst>,
}

/// The engine schema `parts` name, its georef SRID resolved through `crs`.
pub(super) fn build_schema(
    parts: SchemaParts<'_>,
    crs: &CrsContext<'_>,
) -> Result<ArraySchema, LiteError> {
    let SchemaParts {
        name,
        dims,
        attrs,
        tile_extents,
        cell_order,
        tile_order,
        georef,
    } = parts;
    let engine_dims: Vec<DimSpec> = dims
        .iter()
        .map(|d| {
            let dtype = map_dim_type(d.dtype);
            let domain = Domain::new(bound_to_engine(&d.lo), bound_to_engine(&d.hi));
            DimSpec::new(d.name.clone(), dtype, domain)
        })
        .collect();
    let mut builder = ArraySchemaBuilder::new(name);
    if let Some(georef) = georef {
        builder = builder.georef(georef_from_ast(name, georef, &engine_dims, crs)?);
    }
    for d in engine_dims {
        builder = builder.dim(d);
    }
    for a in attrs {
        let spec = AttrSpec::new(a.name.clone(), map_attr_type(a.dtype), a.nullable)
            .with_meta(meta_from_ast(&a.meta));
        builder = builder.attr(spec);
    }
    let extents: Vec<u64> = tile_extents.iter().map(|n| *n as u64).collect();
    builder = builder
        .tile_extents(extents)
        .cell_order(map_cell_order(cell_order))
        .tile_order(map_tile_order(tile_order));
    builder
        .build()
        .map_err(|e| array_error(&format!("CREATE ARRAY {name}"), e))
}

/// The `(system_time, valid_at_ms)` pair an array op carries.
///
/// An array cell carries one valid interval, so a valid-time range
/// predicate is refused. The physical read refuses a system-time scope Lite
/// cannot hold.
pub(super) fn extract_temporal(
    op: &str,
    scope: &TemporalScope,
) -> Result<(SystemTimeScope, Option<i64>), LiteError> {
    let valid = match scope.valid_time {
        ValidTime::Any => None,
        ValidTime::At(ms) => Some(ms),
        ValidTime::Range(lo, hi) => {
            return Err(LiteError::Unsupported {
                detail: format!(
                    "{op}: FOR VALID_TIME FROM {lo} TO {hi} is not supported on array reads; \
                     use FOR VALID_TIME CONTAINS <t>"
                ),
            });
        }
    };
    Ok((scope.system_time, valid))
}

/// Read the schema for `name` from the locked array state.
///
/// Uses `try_lock` because this is called from query-planning context (sync).
/// The array catalog lock is always available during planning — the execution
/// future that holds it does not run until after planning returns.
pub(super) fn load_schema<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    name: &str,
) -> Result<ArraySchema, LiteError> {
    let scoped = crate::storage::snapshot_scope::scoped_pin();
    if let Some(pin_result) =
        crate::engine::array::published::array_state_from_pin(scoped.as_deref(), name)?
    {
        return pin_result
            .map(|s| s.schema.clone())
            .ok_or_else(|| LiteError::BadRequest {
                detail: format!("array '{name}' not found"),
            });
    }
    let state = engine
        .array_state
        .try_lock()
        .map_err(|_| LiteError::LockPoisoned)?;
    state
        .arrays
        .get(name)
        .map(|s| s.schema.clone())
        .ok_or_else(|| LiteError::BadRequest {
            detail: format!("array '{name}' not found"),
        })
}

/// Read `audit_retain_ms` for `name` from the pinned snapshot or locked array state.
///
/// Uses `try_lock` — same rationale as `load_schema`.
pub(super) fn load_audit_retain<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    name: &str,
) -> Result<Option<i64>, LiteError> {
    let scoped = crate::storage::snapshot_scope::scoped_pin();
    if let Some(pin_result) =
        crate::engine::array::published::array_state_from_pin(scoped.as_deref(), name)?
    {
        return pin_result
            .map(|s| s.audit_retain_ms)
            .ok_or_else(|| LiteError::BadRequest {
                detail: format!("array '{name}' not found"),
            });
    }
    let state = engine
        .array_state
        .try_lock()
        .map_err(|_| LiteError::LockPoisoned)?;
    state
        .arrays
        .get(name)
        .map(|s| s.audit_retain_ms)
        .ok_or_else(|| LiteError::BadRequest {
            detail: format!("array '{name}' not found"),
        })
}
