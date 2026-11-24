// SPDX-License-Identifier: Apache-2.0

//! Array data ops: insert_array/delete_array/array_slice/array_agg/
//! array_elementwise/array_flush/array_compact.

use nodedb_sql::temporal::TemporalScope;
use nodedb_sql::{ArrayAggVisitArgs, ArraySliceVisitArgs};

use crate::error::LiteError;
use crate::query::engine::LiteQueryEngine;
use crate::query::visitor::array::{
    ElementwiseCall, lower_array_agg, lower_array_compact, lower_array_elementwise,
    lower_array_flush, lower_array_slice, lower_delete_array, lower_insert_array,
};
use crate::storage::engine::StorageEngine;

use super::LiteFut;

pub(super) fn insert_array<'a, S: StorageEngine + 'a>(
    engine: &'a LiteQueryEngine<S>,
    name: &str,
    rows: &[nodedb_sql::types_array::ArrayInsertRow],
    valid_time: Option<nodedb_sql::types::ValidInterval>,
) -> Result<LiteFut<'a>, LiteError> {
    lower_insert_array(engine, name, rows, valid_time)
}

pub(super) fn delete_array<'a, S: StorageEngine + 'a>(
    engine: &'a LiteQueryEngine<S>,
    name: &str,
    coords: &[Vec<nodedb_sql::types_array::ArrayCoordLiteral>],
) -> Result<LiteFut<'a>, LiteError> {
    lower_delete_array(engine, name, coords)
}

pub(super) fn array_slice<'a, S: StorageEngine + 'a>(
    engine: &'a LiteQueryEngine<S>,
    args: ArraySliceVisitArgs<'_>,
) -> Result<LiteFut<'a>, LiteError> {
    lower_array_slice(engine, args)
}

pub(super) fn array_agg<'a, S: StorageEngine + 'a>(
    engine: &'a LiteQueryEngine<S>,
    args: ArrayAggVisitArgs<'_>,
) -> Result<LiteFut<'a>, LiteError> {
    lower_array_agg(engine, args)
}

pub(super) fn array_elementwise<'a, S: StorageEngine + 'a>(
    engine: &'a LiteQueryEngine<S>,
    left: &str,
    right: &str,
    op: nodedb_sql::types_array::ArrayBinaryOpAst,
    attr: &str,
    temporal: &TemporalScope,
) -> Result<LiteFut<'a>, LiteError> {
    lower_array_elementwise(
        engine,
        ElementwiseCall {
            left,
            right,
            op,
            attr,
            temporal,
        },
    )
}

pub(super) fn array_flush<'a, S: StorageEngine + 'a>(
    engine: &'a LiteQueryEngine<S>,
    name: &str,
) -> Result<LiteFut<'a>, LiteError> {
    lower_array_flush(engine, name)
}

pub(super) fn array_compact<'a, S: StorageEngine + 'a>(
    engine: &'a LiteQueryEngine<S>,
    name: &str,
) -> Result<LiteFut<'a>, LiteError> {
    lower_array_compact(engine, name)
}
