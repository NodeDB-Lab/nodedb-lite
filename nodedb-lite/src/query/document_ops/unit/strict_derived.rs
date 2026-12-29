// SPDX-License-Identifier: Apache-2.0

//! The R-tree entries and vector nodes strict rows derive.
//!
//! A strict row derives them as a columnar row does, through
//! [`RowDerived`]. Each GEOMETRY column is one entry of the collection's
//! R-tree. Each non-NULL VECTOR column is one node of the column's vector
//! index. Both are keyed by the row's document id. Every strict write
//! derives them here, from the first and last image of each row it
//! changed, and stages them into the batch that writes the rows.

use std::collections::BTreeMap;

#[cfg(feature = "columnar")]
use nodedb_crs::CrsContext;
use nodedb_types::columnar::{ColumnDef, ColumnType};
#[cfg(feature = "columnar")]
use nodedb_types::value::Value;

use crate::engine::fts::ordinal_admission::OrdinalAdmission;
use crate::engine::strict::prepared::PreparedStrictUnit;
#[cfg(feature = "columnar")]
use crate::error::LiteError;
#[cfg(feature = "columnar")]
use crate::query::columnar_ops::writes::{RowChange, RowDerived, RowImage};
use crate::storage::engine::StorageEngine;

#[cfg(feature = "columnar")]
use super::strict_commit::StatementRow;

/// The derived entries a strict write stages.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum DerivedEntries {
    /// The R-tree entries and the vector nodes.
    All,
    /// The R-tree entries only.
    Spatial,
    /// The vector nodes only.
    Vectors,
}

impl DerivedEntries {
    /// Whether a column of type `column` derives an entry these name.
    fn keeps(self, column: &ColumnType) -> bool {
        match column {
            ColumnType::Geometry => self != Self::Vectors,
            ColumnType::Vector(_) => self != Self::Spatial,
            _ => false,
        }
    }
}

/// Whether a row of `columns` derives an entry `entries` names.
pub(crate) fn derives(columns: &[ColumnDef], entries: DerivedEntries) -> bool {
    columns
        .iter()
        .any(|column| entries.keeps(&column.column_type))
}

/// The ordinal the derived entries of `source`'s rows stamp.
///
/// A bitemporal collection versions them at its history ordinal. Any other
/// collection draws one under `admission`.
pub(crate) fn derived_ordinal<S: StorageEngine>(
    source: &PreparedStrictUnit<S>,
    admission: OrdinalAdmission<'_>,
) -> i64 {
    if source.schema().bitemporal {
        source.ordinal()
    } else {
        crate::runtime::next_system_ordinal(admission)
    }
}

/// The `entries` that `rows` derive. `rows` are changed rows of strict
/// collection `collection`, whose schema columns are `columns`.
///
/// Every change stamps the ordinal `ordinal` returns. It runs only when a
/// column derives an entry, so a collection with none draws no ordinal.
///
/// Fails with `DataException` for a geometry in an SRID `crs` does not
/// define, or for a value that is not a vector of its column's width. Fails
/// with `Corrupted` for a row image that is not an object.
#[cfg(feature = "columnar")]
pub(crate) fn strict_derived(
    crs: &CrsContext<'_>,
    collection: &str,
    columns: &[ColumnDef],
    rows: &BTreeMap<String, StatementRow>,
    entries: DerivedEntries,
    ordinal: impl FnOnce() -> i64,
) -> Result<RowDerived, LiteError> {
    if !derives(columns, entries) {
        return Ok(RowDerived::default());
    }
    let ordinal = ordinal();
    let cells = |image: Option<&Value>| {
        image
            .map(|image| derived_cells(collection, columns, entries, image))
            .transpose()
    };
    let images = rows
        .values()
        .map(|row| {
            Ok((
                row.document_id.as_str(),
                cells(row.before.as_ref())?,
                cells(row.after.as_ref())?,
            ))
        })
        .collect::<Result<Vec<_>, LiteError>>()?;
    let changes: Vec<RowChange<'_>> = images
        .iter()
        .map(|(id, before, after)| {
            let id: &str = id;
            RowChange {
                before: before.as_deref().map(|values| RowImage { id, values }),
                after: after.as_deref().map(|values| RowImage { id, values }),
                ordinal,
            }
        })
        .collect();
    RowDerived::of(crs, collection, columns, &changes)
}

/// The cells of row object `image` in schema column order. Each column that
/// derives an entry `entries` names holds its value. Every other cell is NULL.
#[cfg(feature = "columnar")]
fn derived_cells(
    collection: &str,
    columns: &[ColumnDef],
    entries: DerivedEntries,
    image: &Value,
) -> Result<Vec<Value>, LiteError> {
    let Value::Object(fields) = image else {
        return Err(LiteError::Corrupted {
            detail: format!("a row image of strict collection '{collection}' is not an object"),
        });
    };
    Ok(columns
        .iter()
        .map(|column| match fields.get(&column.name) {
            Some(value) if entries.keeps(&column.column_type) => value.clone(),
            _ => Value::Null,
        })
        .collect())
}

#[cfg(all(test, feature = "columnar", feature = "spatial", feature = "vector"))]
mod tests {
    use std::sync::Arc;

    use nodedb_mem::EngineId;
    use nodedb_types::geometry::{Geometry, SridGeometry};

    use super::*;
    use crate::engine::spatial::prepared::SpatialStep;
    use crate::engine::vector::prepared_source::PreparedVectorGroup;
    use crate::engine::vector::{VectorIndexKey, VectorState};
    use crate::storage::pagedb_storage::PagedbStorageMem;

    fn columns() -> Vec<ColumnDef> {
        vec![
            ColumnDef::required("id", ColumnType::Int64).with_primary_key(),
            ColumnDef::nullable("loc", ColumnType::Geometry),
            ColumnDef::nullable("emb", ColumnType::Vector(3)),
        ]
    }

    fn point(x: f64) -> Value {
        Value::Geometry(SridGeometry::wgs84(Geometry::point(x, 0.0)))
    }

    fn vector(x: f64) -> Value {
        Value::Array(vec![Value::Float(x), Value::Float(2.0), Value::Float(3.0)])
    }

    fn image(loc: Value, emb: Value) -> Value {
        Value::Object(
            [
                ("id".to_owned(), Value::Integer(1)),
                ("loc".to_owned(), loc),
                ("emb".to_owned(), emb),
            ]
            .into_iter()
            .collect(),
        )
    }

    fn rows(before: Option<Value>, after: Option<Value>) -> BTreeMap<String, StatementRow> {
        BTreeMap::from([(
            "1".to_owned(),
            StatementRow {
                document_id: "1".to_owned(),
                before,
                after,
            },
        )])
    }

    fn derive(
        before: Option<Value>,
        after: Option<Value>,
        entries: DerivedEntries,
    ) -> Result<RowDerived, LiteError> {
        strict_derived(
            &CrsContext::builtin_only(),
            "c",
            &columns(),
            &rows(before, after),
            entries,
            || 7,
        )
    }

    fn shape(steps: &[SpatialStep]) -> Vec<(String, bool)> {
        steps
            .iter()
            .map(|step| (step.doc_id.clone(), step.geometry.is_some()))
            .collect()
    }

    #[test]
    fn a_row_derives_its_geometry_and_vector_entries() -> Result<(), LiteError> {
        let first = image(point(1.0), vector(1.0));
        let inserted = derive(None, Some(first.clone()), DerivedEntries::All)?;
        assert_eq!(shape(&inserted.spatial), [("1".to_owned(), true)]);
        assert_eq!(inserted.vectors.len(), 1);
        assert_eq!(inserted.ordinal, 7);

        let moved = image(point(2.0), vector(1.0));
        let updated = derive(
            Some(first.clone()),
            Some(moved.clone()),
            DerivedEntries::All,
        )?;
        assert_eq!(shape(&updated.spatial), [("1".to_owned(), true)]);
        assert!(updated.vectors.is_empty(), "an equal vector stays");

        let cleared = image(Value::Null, Value::Null);
        let nulled = derive(Some(moved.clone()), Some(cleared), DerivedEntries::All)?;
        assert_eq!(shape(&nulled.spatial), [("1".to_owned(), false)]);
        assert_eq!(nulled.vectors.len(), 1, "the vector node leaves");

        let deleted = derive(Some(moved), None, DerivedEntries::All)?;
        assert_eq!(shape(&deleted.spatial), [("1".to_owned(), false)]);
        Ok(())
    }

    #[test]
    fn a_caller_derives_only_the_entries_it_names() -> Result<(), LiteError> {
        let row = image(point(1.0), vector(1.0));
        let spatial = derive(None, Some(row.clone()), DerivedEntries::Spatial)?;
        assert_eq!(spatial.spatial.len(), 1);
        assert!(spatial.vectors.is_empty());
        let vectors = derive(None, Some(row), DerivedEntries::Vectors)?;
        assert!(vectors.spatial.is_empty());
        assert_eq!(vectors.vectors.len(), 1);
        Ok(())
    }

    #[test]
    fn a_collection_that_derives_nothing_draws_no_ordinal() -> Result<(), LiteError> {
        let columns = vec![ColumnDef::required("id", ColumnType::Int64).with_primary_key()];
        let derived = strict_derived(
            &CrsContext::builtin_only(),
            "c",
            &columns,
            &rows(None, Some(image(Value::Null, Value::Null))),
            DerivedEntries::All,
            || panic!("no column derives an entry"),
        )?;
        assert!(derived.is_empty());
        Ok(())
    }

    async fn vector_state() -> Arc<VectorState<PagedbStorageMem>> {
        let storage = Arc::new(
            PagedbStorageMem::open_in_memory()
                .await
                .expect("in-memory pagedb"),
        );
        let memory = crate::query::engine::test_scoped_memory(
            &crate::query::engine::test_governor(),
            EngineId::Vector,
        );
        Arc::new(VectorState::new(storage, 64, memory))
    }

    /// Stage `before` to `after` for row "1" and commit it alone.
    async fn commit_row_change(
        state: &Arc<VectorState<PagedbStorageMem>>,
        before: Option<Value>,
        after: Option<Value>,
    ) -> Result<(), LiteError> {
        let nodes = derive(before, after, DerivedEntries::Vectors)?.vectors;
        let mut group = PreparedVectorGroup::begin(state).await;
        RowDerived::stage_vectors(state, nodes, &mut group).await?;
        let fts = Arc::new(crate::engine::fts::FtsState::new(
            crate::query::engine::test_governor(),
        ));
        let permit = fts.admit_exclusive().await?;
        group.commit(Arc::clone(&fts.commits), &permit).await
    }

    fn live_count(state: &VectorState<PagedbStorageMem>) -> Option<usize> {
        state
            .hnsw_indices
            .lock()
            .expect("lock")
            .get(&VectorIndexKey::new("c", "emb"))
            .map(|index| index.live_count())
    }

    #[tokio::test]
    async fn derived_vector_nodes_index_bind_and_deindex() {
        let state = vector_state().await;
        let row = image(Value::Null, vector(1.0));
        commit_row_change(&state, None, Some(row.clone()))
            .await
            .expect("index");
        assert_eq!(live_count(&state), Some(1));
        assert_eq!(
            state
                .vector_id_map
                .lock()
                .expect("lock")
                .doc_id(&VectorIndexKey::new("c", "emb"), 0),
            Some("1")
        );
        commit_row_change(&state, Some(row), None)
            .await
            .expect("deindex");
        assert_eq!(live_count(&state), Some(0));
    }

    #[tokio::test]
    async fn a_vector_of_the_wrong_width_derives_nothing() {
        let state = vector_state().await;
        let narrow = image(
            Value::Null,
            Value::Array(vec![Value::Float(1.0), Value::Float(2.0)]),
        );
        let err = commit_row_change(&state, None, Some(narrow))
            .await
            .expect_err("a 2-wide value in a 3-wide column fails");
        assert!(matches!(err, LiteError::DataException { .. }), "{err:?}");
        assert!(state.hnsw_indices.lock().expect("lock").is_empty());
    }
}
