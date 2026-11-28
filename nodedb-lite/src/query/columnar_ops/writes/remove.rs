// SPDX-License-Identifier: Apache-2.0
//! Columnar row deletes with every entry derived from the rows.
//!
//! A row write indexes its GEOMETRY columns into the R-tree, its VECTOR
//! columns into HNSW, and its text into the text index. A delete removes
//! all three. The rows, their R-tree source rows and their vector sources
//! commit in one batch. The live R-tree and HNSW change once it commits.

use nodedb_types::columnar::ColumnDef;
use nodedb_types::value::Value;

use crate::engine::fts::coordinator::TextMutationPermit;
use crate::engine::fts::manager::TextStamp;
use crate::engine::index_integration::deindex_row_text;
use crate::error::LiteError;
use crate::query::engine::LiteQueryEngine;
use crate::storage::engine::StorageEngine;

use super::commit::{SourceParts, commit_derived};
use super::derived::{RowChange, RowDerived, RowImage};

/// The primary key of `row`, as [`delete_rows`] takes it: the one key value,
/// or a `Value::Array` of every component of a composite key in schema order.
pub(crate) fn row_key(columns: &[ColumnDef], row: &[Value]) -> Value {
    let mut components: Vec<Value> = columns
        .iter()
        .zip(row)
        .filter(|(col, _)| col.primary_key)
        .map(|(_, value)| value.clone())
        .collect();
    match components.len() {
        1 => components.pop().unwrap_or(Value::Null),
        _ => Value::Array(components),
    }
}

/// End the current row of each primary key in `keys` at `stamp`, with its
/// R-tree entries, its vector nodes and its text entries, under `permit`.
///
/// A key is one primary-key value, or a `Value::Array` of every component of
/// a composite key in schema order. A key with no current row ends nothing.
/// The caller draws `stamp` under `permit`, and the batch publishes it. The
/// text entries leave after the batch commits.
///
/// Returns how many rows ended. Fails with `BadRequest` on a timeseries
/// collection, which is append-only.
pub(crate) async fn delete_rows<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    permit: &TextMutationPermit,
    collection: &str,
    keys: &[Value],
    stamp: i64,
) -> Result<usize, LiteError> {
    let mut prepared = engine.columnar.prepare_mutation(collection).await?;
    let ended = prepared
        .delete_keys(engine.storage.as_ref(), collection, keys, stamp)
        .await?;
    let ids = ended
        .iter()
        .map(|row| prepared.storage_id_for_row(collection, row))
        .collect::<Result<Vec<_>, _>>()?;
    let changes: Vec<RowChange<'_>> = ids
        .iter()
        .zip(&ended)
        .map(|(id, values)| RowChange {
            before: Some(RowImage { id, values }),
            after: None,
            ordinal: stamp,
        })
        .collect();
    let derived = RowDerived::of(
        &engine.crs_context(),
        collection,
        &prepared.schema().columns,
        &changes,
    )?;
    commit_derived(
        SourceParts::of(engine),
        permit,
        collection,
        prepared,
        &[],
        derived,
    )
    .await?;

    // Columnar text keeps no history: its ended text lives until the purge.
    let text = TextStamp::transient(stamp);
    for id in &ids {
        deindex_row_text(collection, id, &engine.fts_state.manager, text)?;
    }
    Ok(ended.len())
}
