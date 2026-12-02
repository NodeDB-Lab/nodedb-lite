// SPDX-License-Identifier: Apache-2.0
//! Columnar row replacements that move every entry the rows derive.

use nodedb_types::value::Value;

use crate::engine::fts::coordinator::TextMutationPermit;
use crate::error::LiteError;
use crate::query::engine::LiteQueryEngine;
use crate::storage::engine::StorageEngine;

use super::commit::{SourceParts, commit_derived};
use super::derived::{RowChange, RowDerived, RowImage};

/// One row an UPDATE replaces.
pub(crate) struct Replacement {
    /// The current row, as the statement read it.
    pub(crate) prior: Vec<Value>,
    /// The primary key of the current row: the one key value, or a
    /// `Value::Array` of every component of a composite key in schema order.
    pub(crate) key: Value,
    /// The row's new values, in schema column order.
    pub(crate) values: Vec<Value>,
}

/// Replace the current row of each of `rows` at `stamp`, under `permit`.
///
/// Each old version ends at `stamp` and stays as history. The new rows,
/// their outbound entries, and the R-tree entries and vector nodes they
/// move commit in one batch. The caller draws `stamp` under `permit`. A key
/// with no current row replaces nothing.
///
/// Returns the stored values of every replaced row. Fails with
/// `BadRequest` on a timeseries collection, which is append-only.
pub(crate) async fn replace_rows<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    permit: &TextMutationPermit,
    collection: &str,
    rows: Vec<Replacement>,
    stamp: i64,
) -> Result<Vec<Vec<Value>>, LiteError> {
    let mut prepared = engine.columnar.prepare_mutation(collection).await?;
    let mut priors = Vec::with_capacity(rows.len());
    let mut pending = Vec::with_capacity(rows.len());
    for Replacement { prior, key, values } in rows {
        priors.push(prior);
        pending.push((key, values));
    }
    let replaced = prepared.update_rows(collection, pending, stamp)?;
    let mut moved = Vec::with_capacity(replaced.len());
    for (prior, written) in priors.into_iter().zip(replaced) {
        if let Some(written) = written {
            moved.push((prior, written));
        }
    }
    let ids = moved
        .iter()
        .map(|(prior, written)| {
            Ok((
                prepared.storage_id_for_row(collection, prior)?,
                prepared.storage_id_for_row(collection, written)?,
            ))
        })
        .collect::<Result<Vec<_>, LiteError>>()?;
    let changes: Vec<RowChange<'_>> = ids
        .iter()
        .zip(&moved)
        .map(|((old_id, new_id), (prior, written))| RowChange {
            before: Some(RowImage {
                id: old_id,
                values: prior,
            }),
            after: Some(RowImage {
                id: new_id,
                values: written,
            }),
            ordinal: stamp,
        })
        .collect();
    let derived = RowDerived::of(
        &engine.crs_context(),
        collection,
        &prepared.schema().columns,
        &changes,
    )?;
    let written: Vec<Vec<Value>> = moved.into_iter().map(|(_, written)| written).collect();
    commit_derived(
        SourceParts::of(engine),
        permit,
        collection,
        prepared,
        &written,
        derived,
    )
    .await?;
    Ok(written)
}
