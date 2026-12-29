// SPDX-License-Identifier: Apache-2.0

//! Array data ops: insert_array/delete_array/array_slice/array_agg/
//! array_elementwise/array_flush/array_compact.

use nodedb_sql::temporal::TemporalScope;
use nodedb_sql::{ArrayAggVisitArgs, ArraySliceVisitArgs};

use crate::error::LiteError;
use crate::query::engine::LiteQueryEngine;
#[cfg(feature = "array")]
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
    #[cfg(feature = "array")]
    {
        lower_insert_array(engine, name, rows, valid_time)
    }
    #[cfg(not(feature = "array"))]
    {
        let _ = (engine, name, rows, valid_time);
        Err(LiteError::EngineNotCompiled {
            engine: "array",
            feature: "array",
        })
    }
}

pub(super) fn delete_array<'a, S: StorageEngine + 'a>(
    engine: &'a LiteQueryEngine<S>,
    name: &str,
    coords: &[Vec<nodedb_sql::types_array::ArrayCoordLiteral>],
) -> Result<LiteFut<'a>, LiteError> {
    #[cfg(feature = "array")]
    {
        lower_delete_array(engine, name, coords)
    }
    #[cfg(not(feature = "array"))]
    {
        let _ = (engine, name, coords);
        Err(LiteError::EngineNotCompiled {
            engine: "array",
            feature: "array",
        })
    }
}

pub(super) fn array_slice<'a, S: StorageEngine + 'a>(
    engine: &'a LiteQueryEngine<S>,
    args: ArraySliceVisitArgs<'_>,
) -> Result<LiteFut<'a>, LiteError> {
    #[cfg(feature = "array")]
    {
        lower_array_slice(engine, args)
    }
    #[cfg(not(feature = "array"))]
    {
        let _ = (engine, args);
        Err(LiteError::EngineNotCompiled {
            engine: "array",
            feature: "array",
        })
    }
}

pub(super) fn array_agg<'a, S: StorageEngine + 'a>(
    engine: &'a LiteQueryEngine<S>,
    args: ArrayAggVisitArgs<'_>,
) -> Result<LiteFut<'a>, LiteError> {
    #[cfg(feature = "array")]
    {
        lower_array_agg(engine, args)
    }
    #[cfg(not(feature = "array"))]
    {
        let _ = (engine, args);
        Err(LiteError::EngineNotCompiled {
            engine: "array",
            feature: "array",
        })
    }
}

pub(super) fn array_elementwise<'a, S: StorageEngine + 'a>(
    engine: &'a LiteQueryEngine<S>,
    left: &str,
    right: &str,
    op: nodedb_sql::types_array::ArrayBinaryOpAst,
    attr: &str,
    temporal: &TemporalScope,
) -> Result<LiteFut<'a>, LiteError> {
    #[cfg(feature = "array")]
    {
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
    #[cfg(not(feature = "array"))]
    {
        let _ = (engine, left, right, op, attr, temporal);
        Err(LiteError::EngineNotCompiled {
            engine: "array",
            feature: "array",
        })
    }
}

pub(super) fn array_flush<'a, S: StorageEngine + 'a>(
    engine: &'a LiteQueryEngine<S>,
    name: &str,
) -> Result<LiteFut<'a>, LiteError> {
    #[cfg(feature = "array")]
    {
        lower_array_flush(engine, name)
    }
    #[cfg(not(feature = "array"))]
    {
        let _ = (engine, name);
        Err(LiteError::EngineNotCompiled {
            engine: "array",
            feature: "array",
        })
    }
}

pub(super) fn array_compact<'a, S: StorageEngine + 'a>(
    engine: &'a LiteQueryEngine<S>,
    name: &str,
) -> Result<LiteFut<'a>, LiteError> {
    #[cfg(feature = "array")]
    {
        lower_array_compact(engine, name)
    }
    #[cfg(not(feature = "array"))]
    {
        let _ = (engine, name);
        Err(LiteError::EngineNotCompiled {
            engine: "array",
            feature: "array",
        })
    }
}
