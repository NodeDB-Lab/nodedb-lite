// SPDX-License-Identifier: Apache-2.0

//! `NodeDb::array_put_cells`: the bulk load of array cells.
//!
//! The contract matches Origin's `ArrayPutBatch` load:
//! - A cell holds one coordinate per dim and one value per attr, in schema
//!   order.
//! - An `INTEGER` coordinate fills an `INT64`, `TIMESTAMP` or `FLOAT64`
//!   dim. A `FLOAT` fills a `FLOAT64` dim. A `STRING` fills a `STRING` dim.
//! - An `INTEGER` fills an integer or float attr, narrowed to its width. A
//!   `FLOAT` fills a float attr. `NULL` fills a nullable attr only.
//! - A value past its attr width, or a coordinate outside its dim domain,
//!   is SQLSTATE `22003`.
//!
//! Lite checks every cell before it writes one, so a refused cell writes
//! nothing. Each cell is written at the load's system time. It is valid
//! for all time, as an `INSERT` with no `VALID_TIME` tail writes it.

use nodedb_array::query::region::ArrayRegion;
use nodedb_array::query::slice::{DimRange, Slice};
use nodedb_array::schema::{ArraySchema, AttrSpec, AttrType, DimSpec, DimType};
use nodedb_array::types::cell_value::value::CellValue;
use nodedb_array::types::coord::value::CoordValue;
use nodedb_sql::types::ValidInterval;
use nodedb_types::error::{NodeDbError, NodeDbResult};
use nodedb_types::protocol::ArrayCellWrite;
use nodedb_types::value::Value;

use crate::engine::array::engine::CellWrite;
use crate::error::LiteError;
use crate::runtime::now_millis_i64;
use crate::storage::engine::StorageEngine;

use super::core::NodeDbLite;

impl<S: StorageEngine> NodeDbLite<S> {
    /// Load `cells` into array `array`. Returns the cells loaded.
    pub(crate) async fn array_put_cells_impl(
        &self,
        array: &str,
        cells: Vec<ArrayCellWrite>,
    ) -> NodeDbResult<u64> {
        if cells.is_empty() {
            return Ok(0);
        }
        let schema = self
            .array_state
            .lock()
            .await
            .arrays
            .get(array)
            .map(|state| state.schema.clone())
            .ok_or_else(|| {
                NodeDbError::from(LiteError::BadRequest {
                    detail: format!("array_put_cells: array '{array}' not found"),
                })
            })?;
        let decoded = cells
            .iter()
            .enumerate()
            .map(|(index, cell)| decode_cell(&schema, index, cell))
            .collect::<Result<Vec<_>, LiteError>>()
            .map_err(NodeDbError::from)?;
        let now = now_millis_i64();
        let (valid_from_ms, valid_until_ms) = ValidInterval::stored_bounds(None);
        let writes = decoded
            .into_iter()
            .map(|(coord, attrs)| CellWrite {
                coord,
                attrs,
                system_from_ms: now,
                valid_from_ms,
                valid_until_ms,
            })
            .collect();
        self.array_writer()
            .put_cells(array, writes)
            .await
            .map_err(NodeDbError::from)
    }
}

/// The engine coordinate and attrs of cell `index` of a load into `schema`.
fn decode_cell(
    schema: &ArraySchema,
    index: usize,
    cell: &ArrayCellWrite,
) -> Result<(Vec<CoordValue>, Vec<CellValue>), LiteError> {
    let at = |detail: String| format!("array '{}' cell {index}: {detail}", schema.name);
    if cell.coords.len() != schema.dims.len() || cell.attrs.len() != schema.attrs.len() {
        return Err(LiteError::BadRequest {
            detail: at(format!(
                "{} coords and {} attrs, the array has {} dims and {} attrs",
                cell.coords.len(),
                cell.attrs.len(),
                schema.dims.len(),
                schema.attrs.len()
            )),
        });
    }
    let coord = cell
        .coords
        .iter()
        .zip(&schema.dims)
        .map(|(v, dim)| decode_coord(v, dim).map_err(|d| LiteError::BadRequest { detail: at(d) }))
        .collect::<Result<Vec<_>, _>>()?;
    let domain = Slice::new(
        schema
            .dims
            .iter()
            .map(|d| Some(DimRange::new(d.domain.lo.clone(), d.domain.hi.clone())))
            .collect(),
    );
    if !ArrayRegion::new(domain, None).prepare().contains(&coord) {
        return Err(LiteError::NumericValueOutOfRange {
            detail: at(format!("coordinate {coord:?} is outside the dim domains")),
        });
    }
    let attrs = cell
        .attrs
        .iter()
        .zip(&schema.attrs)
        .map(|(v, spec)| decode_attr(v, spec).map_err(|e| e.at(&at)))
        .collect::<Result<Vec<_>, _>>()?;
    Ok((coord, attrs))
}

fn decode_coord(v: &Value, dim: &DimSpec) -> Result<CoordValue, String> {
    match (v, dim.dtype) {
        (Value::Integer(n), DimType::Int64) => Ok(CoordValue::Int64(*n)),
        (Value::Integer(n), DimType::TimestampMs) => Ok(CoordValue::TimestampMs(*n)),
        (Value::Integer(n), DimType::Float64) => Ok(CoordValue::Float64(*n as f64)),
        (Value::Float(f), DimType::Float64) => Ok(CoordValue::Float64(*f)),
        (Value::String(s), DimType::String) => Ok(CoordValue::String(s.clone())),
        (Value::Null, _) => Err(format!("dim '{}' takes no NULL", dim.name)),
        (other, dtype) => Err(format!(
            "dim '{}' is {dtype:?}, the coordinate is {other:?}",
            dim.name
        )),
    }
}

/// Why one attr value does not load.
enum AttrRefusal {
    OutOfRange(String),
    Mismatch(String),
}

impl AttrRefusal {
    fn at(self, at: &impl Fn(String) -> String) -> LiteError {
        match self {
            AttrRefusal::OutOfRange(d) => LiteError::NumericValueOutOfRange { detail: at(d) },
            AttrRefusal::Mismatch(d) => LiteError::BadRequest { detail: at(d) },
        }
    }
}

fn decode_attr(v: &Value, spec: &AttrSpec) -> Result<CellValue, AttrRefusal> {
    let narrowed = |r: Result<CellValue, nodedb_array::types::cell_value::NarrowError>| {
        r.map_err(|e| {
            let detail = format!("attr '{}': {e}", spec.name);
            if e.is_out_of_range() {
                AttrRefusal::OutOfRange(detail)
            } else {
                AttrRefusal::Mismatch(detail)
            }
        })
    };
    match (v, spec.dtype) {
        (Value::Null, _) if spec.nullable => Ok(CellValue::Null),
        (Value::Null, _) => Err(AttrRefusal::Mismatch(format!(
            "attr '{}' is NOT NULL",
            spec.name
        ))),
        (Value::Integer(n), t) => narrowed(CellValue::from_int_literal(*n, t)),
        (Value::Float(f), t) => narrowed(CellValue::from_float_literal(*f, t)),
        (Value::String(s), AttrType::String) => Ok(CellValue::String(s.clone())),
        (Value::Bytes(b), AttrType::Bytes) => Ok(CellValue::Bytes(b.clone())),
        (other, t) => Err(AttrRefusal::Mismatch(format!(
            "attr '{}' is {}, the value is {other:?}",
            spec.name,
            t.sql_name()
        ))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use nodedb_array::schema::ArraySchemaBuilder;
    use nodedb_array::types::domain::{Domain, DomainBound};

    fn schema() -> ArraySchema {
        ArraySchemaBuilder::new("scene")
            .dim(DimSpec::new(
                "y",
                DimType::Int64,
                Domain::new(DomainBound::Int64(0), DomainBound::Int64(15)),
            ))
            .attr(AttrSpec::new("b1", AttrType::UInt16, true))
            .attr(AttrSpec::new("ndvi", AttrType::Float32, true))
            .tile_extents(vec![16])
            .build()
            .unwrap()
    }

    fn cell(y: i64, b1: Value, ndvi: Value) -> ArrayCellWrite {
        ArrayCellWrite {
            coords: vec![Value::Integer(y)],
            attrs: vec![b1, ndvi],
        }
    }

    #[test]
    fn values_narrow_to_their_attr_types() {
        let (coord, attrs) = decode_cell(
            &schema(),
            0,
            &cell(3, Value::Integer(65535), Value::Float(0.5)),
        )
        .unwrap();
        assert_eq!(coord, vec![CoordValue::Int64(3)]);
        assert_eq!(
            attrs,
            vec![CellValue::UInt16(65535), CellValue::Float32(0.5)]
        );
    }

    #[test]
    fn each_refusal_keeps_its_class() {
        let s = schema();
        let past_width = decode_cell(&s, 0, &cell(0, Value::Integer(65536), Value::Null));
        assert!(matches!(
            past_width,
            Err(LiteError::NumericValueOutOfRange { .. })
        ));
        let outside = decode_cell(&s, 0, &cell(16, Value::Null, Value::Null));
        assert!(matches!(
            outside,
            Err(LiteError::NumericValueOutOfRange { .. })
        ));
        let float_in_int = decode_cell(&s, 0, &cell(0, Value::Float(1.5), Value::Null));
        assert!(matches!(float_in_int, Err(LiteError::BadRequest { .. })));
        let ragged = ArrayCellWrite {
            coords: vec![Value::Integer(0)],
            attrs: vec![Value::Null],
        };
        assert!(matches!(
            decode_cell(&s, 0, &ragged),
            Err(LiteError::BadRequest { .. })
        ));
    }

    // The sync op log appends with `block_in_place`, which needs the
    // multi-thread runtime.
    #[tokio::test(flavor = "multi_thread")]
    async fn array_put_cells_loads_every_cell_or_none() {
        use nodedb_client::NodeDb;

        let storage = crate::storage::pagedb_storage::PagedbStorageMem::open_in_memory()
            .await
            .expect("storage");
        let db = NodeDbLite::open(storage).await.expect("open");
        db.create_array("scene", schema()).await.expect("create");

        let loaded = db
            .array_put_cells(
                "scene",
                vec![
                    cell(1, Value::Integer(10), Value::Float(0.25)),
                    cell(2, Value::Integer(20), Value::Null),
                ],
            )
            .await
            .expect("load");
        assert_eq!(loaded, 2);
        assert_eq!(db.array_put_cells("scene", Vec::new()).await.unwrap(), 0);

        let refused = db
            .array_put_cells(
                "scene",
                vec![
                    cell(3, Value::Integer(30), Value::Null),
                    cell(4, Value::Integer(70_000), Value::Null),
                ],
            )
            .await;
        assert!(refused.is_err(), "a value past UINT16 refuses the load");

        let cells = db
            .array_slice("scene", vec![None], None)
            .await
            .expect("slice");
        let mut b1: Vec<CellValue> = cells.into_iter().map(|c| c.attrs[0].clone()).collect();
        b1.sort_by_key(CellValue::as_i64);
        assert_eq!(
            b1,
            vec![CellValue::UInt16(10), CellValue::UInt16(20)],
            "the refused load wrote none of its cells"
        );
        let missing = db
            .array_put_cells("absent", vec![cell(0, Value::Null, Value::Null)])
            .await;
        assert!(missing.is_err());
    }
}
