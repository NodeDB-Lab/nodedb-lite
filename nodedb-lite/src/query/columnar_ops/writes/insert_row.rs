// SPDX-License-Identifier: Apache-2.0
//! One columnar row committed with the R-tree entries and vector nodes it
//! derives.

use nodedb_types::value::Value;

use crate::engine::fts::coordinator::TextMutationPermit;
use crate::engine::fts::ordinal_admission::SystemStamp;
use crate::error::LiteError;
use crate::query::engine::LiteQueryEngine;
use crate::storage::engine::StorageEngine;

use super::commit::{SourceParts, commit_derived};
use super::derived::RowDerived;

/// Insert `row` into columnar collection `collection` at `stamp`, under
/// `permit`.
///
/// The row replaces a stored row of the same key. The row, its outbound
/// entry, its R-tree entries and its vector nodes commit in one batch. An
/// entry of a replaced row moves to the new values. The caller draws
/// `stamp` under `permit` right before this call, and the batch publishes
/// it.
///
/// Fails with `DataException` for a geometry in an undefined SRID, or a
/// value that is not a vector of its column's width.
pub(crate) async fn insert_row<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    permit: &TextMutationPermit,
    collection: &str,
    row: Vec<Value>,
    stamp: i64,
) -> Result<(), LiteError> {
    let mut prepared = engine.columnar.prepare_mutation(collection).await?;
    let rows = vec![row];
    let priors = prepared
        .current_images(engine.storage.as_ref(), collection, &rows)
        .await?;
    let mark = prepared.effects().len();
    let written = prepared.insert_rows(collection, rows, false, false, SystemStamp::At(stamp))?;
    let derived = RowDerived::of_effects(
        &engine.crs_context(),
        collection,
        &prepared.schema().columns,
        prepared.effects().get(mark..).unwrap_or_default(),
        &priors,
    )?;
    commit_derived(
        SourceParts::of(engine),
        permit,
        collection,
        prepared,
        &written,
        derived,
    )
    .await
}
