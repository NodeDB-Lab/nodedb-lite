// SPDX-License-Identifier: Apache-2.0
//! The R-tree entries and vector nodes a columnar row derives.
//!
//! Each GEOMETRY column of a row is one entry of its collection's R-tree.
//! Each non-NULL VECTOR column is one node of the column's vector index.
//! Both are keyed by the row's storage id. Every columnar write derives its
//! changes here, from the image of each row before and after the write, and
//! stages them into the batch that writes the rows. A strict write derives
//! its changes here too, through the strict unit's `strict_derived`.

use std::collections::{BTreeMap, HashMap};

use nodedb_crs::CrsContext;
use nodedb_types::columnar::{ColumnDef, ColumnType};
use nodedb_types::value::Value;

use crate::engine::columnar::store::{ColumnarRowEffect, storage_id_for_encoded_key};
use crate::engine::spatial::prepared::SpatialStep;
use crate::engine::spatial::row_steps::{RowWrite, row_steps};
use crate::engine::vector::prepared_source::{
    PreparedVectorGroup, VectorSourceMutation, index_configured, vector_value,
};
use crate::engine::vector::{VectorIndexKey, VectorState};
use crate::error::LiteError;
use crate::storage::engine::StorageEngine;

/// One image of a columnar row: its storage id and its values in schema
/// column order.
#[derive(Clone, Copy)]
pub(crate) struct RowImage<'a> {
    pub(crate) id: &'a str,
    pub(crate) values: &'a [Value],
}

/// One row a columnar write changed.
pub(crate) struct RowChange<'a> {
    /// The row before the write. `None` when no row was stored.
    pub(crate) before: Option<RowImage<'a>>,
    /// The row after the write. `None` when the write ends the row.
    pub(crate) after: Option<RowImage<'a>>,
    /// The system-time ordinal the write stamps the row with.
    pub(crate) ordinal: i64,
}

/// The R-tree steps and vector node changes of a set of row changes, staged
/// for the rows' own batch.
#[derive(Default)]
pub(crate) struct RowDerived {
    /// The R-tree steps of every GEOMETRY column, in change order.
    pub(crate) spatial: Vec<SpatialStep>,
    /// The node changes of every VECTOR column, per index, in change order.
    pub(crate) vectors: BTreeMap<VectorIndexKey, Vec<VectorSourceMutation>>,
    /// The highest ordinal of the changes. The R-tree changes stamp it.
    pub(crate) ordinal: i64,
}

impl RowDerived {
    /// The derived changes of `changes` to rows of `collection`, whose
    /// schema columns are `columns`.
    ///
    /// A row that keeps its storage id changes only the entries of columns
    /// whose value differs. A row that moves to another storage id leaves
    /// every entry of the old id and gains every entry of the new one. A new
    /// vector upserts its node, and a vector that leaves deletes it.
    ///
    /// Fails with `DataException` for a geometry in an SRID `crs` does not
    /// define, or for a value that is not a vector of its column's width.
    pub(crate) fn of(
        crs: &CrsContext<'_>,
        collection: &str,
        columns: &[ColumnDef],
        changes: &[RowChange<'_>],
    ) -> Result<Self, LiteError> {
        let mut derived = Self::default();
        for change in changes {
            derived.ordinal = derived.ordinal.max(change.ordinal);
            derived.spatial.extend(row_steps(
                RowWrite {
                    collection,
                    columns,
                    before: change.before.map(|image| (image.id, image.values)),
                    after: change.after.map(|image| (image.id, image.values)),
                },
                crs,
            )?);
            for (index, col) in columns.iter().enumerate() {
                let ColumnType::Vector(dim) = &col.column_type else {
                    continue;
                };
                let key = VectorIndexKey::new(collection, &col.name);
                for step in vector_steps(change, index) {
                    let mutation = match step {
                        VectorStep::Upsert { id, value } => {
                            let Some(vector) =
                                vector_value(collection, &col.name, value, *dim as usize)?
                            else {
                                continue;
                            };
                            VectorSourceMutation::Upsert {
                                document_id: id.to_owned(),
                                vector,
                                ordinal: change.ordinal,
                            }
                        }
                        VectorStep::Delete { id } => VectorSourceMutation::Delete {
                            document_id: id.to_owned(),
                            ordinal: change.ordinal,
                        },
                    };
                    derived
                        .vectors
                        .entry(key.clone())
                        .or_default()
                        .push(mutation);
                }
            }
        }
        Ok(derived)
    }

    /// The derived changes of `effects`, the row effects one write staged
    /// on a candidate of `collection`, in staging order.
    ///
    /// `priors` holds, by storage id, the image each row held before the
    /// write. A row with no entry was absent. A later effect on the same row
    /// changes it from the image the earlier effect left.
    pub(crate) fn of_effects(
        crs: &CrsContext<'_>,
        collection: &str,
        columns: &[ColumnDef],
        effects: &[ColumnarRowEffect],
        priors: &HashMap<String, Vec<Value>>,
    ) -> Result<Self, LiteError> {
        let ids: Vec<String> = effects
            .iter()
            .map(|effect| storage_id_for_encoded_key(&effect.encoded_key))
            .collect();
        let mut current: HashMap<&str, &[Value]> = priors
            .iter()
            .map(|(id, values)| (id.as_str(), values.as_slice()))
            .collect();
        let mut changes = Vec::with_capacity(effects.len());
        for (id, effect) in ids.iter().zip(effects) {
            let id = id.as_str();
            let before = current
                .get(id)
                .copied()
                .map(|values| RowImage { id, values });
            let after = effect
                .values
                .as_deref()
                .map(|values| RowImage { id, values });
            changes.push(RowChange {
                before,
                after,
                ordinal: effect.ordinal,
            });
            match effect.values.as_deref() {
                Some(values) => {
                    current.insert(id, values);
                }
                None => {
                    current.remove(id);
                }
            }
        }
        Self::of(crs, collection, columns, &changes)
    }

    /// The derived changes of ending each row of `ended` at `ordinal`. Each
    /// entry is a row's storage id and its values.
    pub(crate) fn of_ended(
        crs: &CrsContext<'_>,
        collection: &str,
        columns: &[ColumnDef],
        ended: &[(String, Vec<Value>)],
        ordinal: i64,
    ) -> Result<Self, LiteError> {
        let changes: Vec<RowChange<'_>> = ended
            .iter()
            .map(|(id, values)| RowChange {
                before: Some(RowImage { id, values }),
                after: None,
                ordinal,
            })
            .collect();
        Self::of(crs, collection, columns, &changes)
    }

    /// Whether the changes derive no R-tree step and no vector node change.
    pub(crate) fn is_empty(&self) -> bool {
        self.spatial.is_empty() && self.vectors.is_empty()
    }

    /// Add the changes of `other`, after these.
    pub(crate) fn extend(&mut self, other: Self) {
        self.ordinal = self.ordinal.max(other.ordinal);
        self.spatial.extend(other.spatial);
        for (key, mutations) in other.vectors {
            self.vectors.entry(key).or_default().extend(mutations);
        }
    }

    /// Stage every vector node change into `group`, one source per index.
    ///
    /// An index the changes upsert into takes every change, and an upsert
    /// creates an index that was never configured. An index the changes
    /// only delete from takes them when it is configured. One that was
    /// never configured holds no node, so it stages nothing.
    pub(crate) async fn stage_vectors<S: StorageEngine>(
        vector_state: &VectorState<S>,
        vectors: BTreeMap<VectorIndexKey, Vec<VectorSourceMutation>>,
        group: &mut PreparedVectorGroup<S>,
    ) -> Result<(), LiteError> {
        for (key, mutations) in vectors {
            let upserts = mutations
                .iter()
                .any(|mutation| matches!(mutation, VectorSourceMutation::Upsert { .. }));
            if !upserts && !index_configured(vector_state, &key).await? {
                continue;
            }
            group.push(key, mutations, false).await?;
        }
        Ok(())
    }
}

/// The prior images a batch resolver read, by the storage id of the effect
/// each resolved row staged.
///
/// `observed[i]` is the stored image row `i` resolved against, and
/// `effects[i]` is the effect row `i` staged. A resolver reads rows the
/// batch wrote before, so only the first image of each id is the image
/// before the batch.
///
/// Fails with `Storage` when the counts differ: each resolved row stages
/// one effect.
pub(crate) fn observed_priors(
    collection: &str,
    effects: &[ColumnarRowEffect],
    observed: Vec<Option<Vec<Value>>>,
) -> Result<HashMap<String, Vec<Value>>, LiteError> {
    if effects.len() != observed.len() {
        return Err(LiteError::Storage {
            detail: format!(
                "columnar write on '{collection}' staged {} row effects for {} resolved rows",
                effects.len(),
                observed.len()
            ),
        });
    }
    let mut first: HashMap<String, Option<Vec<Value>>> = HashMap::with_capacity(effects.len());
    for (effect, prior) in effects.iter().zip(observed) {
        first
            .entry(storage_id_for_encoded_key(&effect.encoded_key))
            .or_insert(prior);
    }
    Ok(first
        .into_iter()
        .filter_map(|(id, prior)| prior.map(|values| (id, values)))
        .collect())
}

/// One node change of one VECTOR column.
enum VectorStep<'a> {
    Upsert { id: &'a str, value: &'a Value },
    Delete { id: &'a str },
}

/// The node changes of the VECTOR column at `index` for `change`.
fn vector_steps<'a>(change: &RowChange<'a>, index: usize) -> Vec<VectorStep<'a>> {
    let present = |image: Option<RowImage<'a>>| {
        image.and_then(|image| {
            image
                .values
                .get(index)
                .filter(|value| !value.is_null())
                .map(|value| (image.id, value))
        })
    };
    let old = present(change.before);
    let new = present(change.after);
    let same_row = matches!(
        (change.before, change.after),
        (Some(before), Some(after)) if before.id == after.id
    );
    let mut steps = Vec::new();
    if same_row {
        match (old, new) {
            (Some((_, old)), Some((_, new))) if old == new => {}
            (_, Some((id, value))) => steps.push(VectorStep::Upsert { id, value }),
            (Some((id, _)), None) => steps.push(VectorStep::Delete { id }),
            (None, None) => {}
        }
        return steps;
    }
    if let Some((id, _)) = old {
        steps.push(VectorStep::Delete { id });
    }
    if let Some((id, value)) = new {
        steps.push(VectorStep::Upsert { id, value });
    }
    steps
}

#[cfg(test)]
mod tests {
    use super::*;

    fn image<'a>(id: &'a str, values: &'a [Value]) -> Option<RowImage<'a>> {
        Some(RowImage { id, values })
    }

    fn shape(steps: &[VectorStep<'_>]) -> Vec<String> {
        steps
            .iter()
            .map(|step| match step {
                VectorStep::Upsert { id, .. } => format!("upsert {id}"),
                VectorStep::Delete { id } => format!("delete {id}"),
            })
            .collect()
    }

    #[test]
    fn vector_steps_follow_the_value_and_the_row_id() {
        let vector = |x: f64| Value::Array(vec![Value::Float(x), Value::Float(0.0)]);
        let first = [Value::Integer(1), vector(1.0)];
        let cleared = [Value::Integer(1), Value::Null];
        let moved = [Value::Integer(2), vector(2.0)];
        let change = |before, after| RowChange {
            before,
            after,
            ordinal: 1,
        };

        let inserted = change(None, image("1", &first));
        assert_eq!(shape(&vector_steps(&inserted, 1)), ["upsert 1"]);

        let same = change(image("1", &first), image("1", &first));
        assert!(vector_steps(&same, 1).is_empty(), "an equal vector stays");

        let gone = change(image("1", &first), image("1", &cleared));
        assert_eq!(shape(&vector_steps(&gone, 1)), ["delete 1"]);

        let rekeyed = change(image("1", &first), image("2", &moved));
        assert_eq!(shape(&vector_steps(&rekeyed, 1)), ["delete 1", "upsert 2"]);

        let ended = change(image("2", &moved), None);
        assert_eq!(shape(&vector_steps(&ended, 1)), ["delete 2"]);
    }
}
