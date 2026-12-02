// SPDX-License-Identifier: Apache-2.0

//! The R-tree steps a write of a strict or columnar row stages.
//!
//! Each GEOMETRY column of a row is one field of its collection's spatial
//! index, keyed by the row's storage id. A row write stages its steps into
//! the row's own commit, so the live R-tree changes only after the row is
//! durable.

use nodedb_crs::CrsContext;
use nodedb_types::columnar::{ColumnDef, ColumnType};
use nodedb_types::value::Value;

use crate::engine::index_integration::row_geometries;
use crate::error::LiteError;

use super::prepared::SpatialStep;

/// One row write, as its R-tree steps see it.
pub(crate) struct RowWrite<'a> {
    pub(crate) collection: &'a str,
    /// The column definitions, in schema order.
    pub(crate) columns: &'a [ColumnDef],
    /// The storage id and values of the row before the write. `None` when
    /// no row was stored.
    pub(crate) before: Option<(&'a str, &'a [Value])>,
    /// The storage id and values of the row after the write. `None` when
    /// the write deletes the row.
    pub(crate) after: Option<(&'a str, &'a [Value])>,
}

/// The steps that move the R-tree entries of `write`'s row from its
/// before image to its after image.
///
/// A row that keeps its storage id changes only the GEOMETRY columns whose
/// value differs. A row that moves to another storage id leaves every entry
/// of the old id and indexes every geometry at the new one.
///
/// Fails with `DataException` for an SRID `crs` does not define.
pub(crate) fn row_steps(
    write: RowWrite<'_>,
    crs: &CrsContext<'_>,
) -> Result<Vec<SpatialStep>, LiteError> {
    let RowWrite {
        collection,
        columns,
        before,
        after,
    } = write;
    let geometry_columns = || {
        columns
            .iter()
            .filter(|col| matches!(col.column_type, ColumnType::Geometry))
    };
    let mut steps = Vec::new();
    let same_row = matches!((before, after), (Some((old, _)), Some((new, _))) if old == new);
    if let Some((old_id, _)) = before
        && !same_row
    {
        for col in geometry_columns() {
            steps.push(SpatialStep::remove(collection, &col.name, old_id));
        }
    }
    let Some((new_id, new_values)) = after else {
        return Ok(steps);
    };
    let indexed = row_geometries(columns, new_values, crs)?;
    let old_values = before.filter(|_| same_row).map(|(_, values)| values);
    for (index, col) in columns.iter().enumerate() {
        if !matches!(col.column_type, ColumnType::Geometry) {
            continue;
        }
        if let Some(old_values) = old_values
            && old_values.get(index) == new_values.get(index)
        {
            continue;
        }
        match indexed
            .iter()
            .find(|(field, _)| *field == col.name.as_str())
        {
            Some((field, geometry)) => {
                steps.push(SpatialStep::put(
                    collection,
                    field,
                    new_id,
                    geometry.clone(),
                ));
            }
            None if old_values.is_some() => {
                steps.push(SpatialStep::remove(collection, &col.name, new_id));
            }
            None => {}
        }
    }
    Ok(steps)
}

#[cfg(test)]
mod tests {
    use nodedb_types::geometry::{Geometry, SridGeometry};

    use super::*;

    fn columns() -> Vec<ColumnDef> {
        vec![
            ColumnDef::required("id", ColumnType::Int64).with_primary_key(),
            ColumnDef::nullable("loc", ColumnType::Geometry),
            ColumnDef::nullable("alt", ColumnType::Geometry),
        ]
    }

    fn point(x: f64) -> Value {
        Value::Geometry(SridGeometry::wgs84(Geometry::point(x, 0.0)))
    }

    fn shape(steps: &[SpatialStep]) -> Vec<(String, String, bool)> {
        steps
            .iter()
            .map(|step| {
                (
                    step.field.clone(),
                    step.doc_id.clone(),
                    step.geometry.is_some(),
                )
            })
            .collect()
    }

    #[test]
    fn steps_follow_the_changed_columns_and_the_row_id() {
        let columns = columns();
        let crs = CrsContext::builtin_only();
        let first = [Value::Integer(1), point(1.0), Value::Null];
        let inserted = row_steps(
            RowWrite {
                collection: "c",
                columns: &columns,
                before: None,
                after: Some(("1", &first)),
            },
            &crs,
        )
        .unwrap();
        assert_eq!(shape(&inserted), vec![("loc".into(), "1".into(), true)]);

        let moved = [Value::Integer(1), Value::Null, point(2.0)];
        let patched = row_steps(
            RowWrite {
                collection: "c",
                columns: &columns,
                before: Some(("1", &first)),
                after: Some(("1", &moved)),
            },
            &crs,
        )
        .unwrap();
        assert_eq!(
            shape(&patched),
            vec![
                ("loc".into(), "1".into(), false),
                ("alt".into(), "1".into(), true)
            ]
        );

        let rekeyed = [Value::Integer(2), Value::Null, point(2.0)];
        let renamed = row_steps(
            RowWrite {
                collection: "c",
                columns: &columns,
                before: Some(("1", &moved)),
                after: Some(("2", &rekeyed)),
            },
            &crs,
        )
        .unwrap();
        assert_eq!(
            shape(&renamed),
            vec![
                ("loc".into(), "1".into(), false),
                ("alt".into(), "1".into(), false),
                ("alt".into(), "2".into(), true)
            ]
        );

        let deleted = row_steps(
            RowWrite {
                collection: "c",
                columns: &columns,
                before: Some(("2", &rekeyed)),
                after: None,
            },
            &crs,
        )
        .unwrap();
        assert_eq!(deleted.len(), 2);
        assert!(deleted.iter().all(|step| step.geometry.is_none()));
    }
}
