// SPDX-License-Identifier: Apache-2.0

//! Fast-path check for strict collections with no text, sparse, or FTS state.

use nodedb_types::columnar::ColumnType;
use nodedb_types::value::Value;

#[cfg(not(feature = "fts"))]
use super::PreparedDerivedPublication;
#[cfg(feature = "fts")]
use super::{PreparedDerivedPublication, prepare_strict_derived_with_removals};
#[cfg(feature = "fts")]
use crate::engine::fts::manager::TextStamp;
use crate::engine::sparse_vector::prepared::PreparedSparseDocuments;
use crate::error::LiteError;
#[cfg(feature = "fts")]
use crate::nodedb::lock_ext::LockExt;
use crate::query::engine::LiteQueryEngine;
use crate::storage::engine::StorageEngine;

/// Prepare derived publications for a strict collection write.
///
/// Strict collections with zero `String` columns, zero `SparseVector` columns,
/// and no declared FTS index skip sparse/FTS locking and the unconditional
/// `checkpoint_incomplete_op()` metadata write.
#[cfg(feature = "fts")]
pub(crate) async fn prepare_strict_derived_publication<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    collection: &str,
    rows: &[(&str, Option<Value>)],
    stamp: TextStamp,
    sync_enabled: bool,
) -> Result<PreparedDerivedPublication<S>, LiteError> {
    if strict_skips_derived_publication(engine, collection) {
        return Ok(PreparedDerivedPublication::empty(
            engine,
            PreparedSparseDocuments::empty(collection),
        ));
    }
    prepare_strict_derived_with_removals(engine, collection, rows, stamp, sync_enabled, &[]).await
}

#[cfg(not(feature = "fts"))]
pub(crate) fn prepare_strict_derived_publication_no_fts<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    collection: &str,
    rows: &[(&str, Option<Value>)],
    ordinal: i64,
) -> Result<PreparedDerivedPublication<S>, LiteError> {
    let Some(schema) = engine.strict.schema(collection) else {
        return super::prepare_collection_no_fts(engine, collection, rows, ordinal, None);
    };
    if !schema
        .columns
        .iter()
        .any(|c| matches!(c.column_type, ColumnType::SparseVector))
    {
        return Ok(PreparedDerivedPublication::empty(
            engine,
            PreparedSparseDocuments::empty(collection),
        ));
    }
    super::prepare_collection_no_fts(engine, collection, rows, ordinal, None)
}

#[cfg(feature = "fts")]
pub(super) fn strict_skips_derived_publication<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    collection: &str,
) -> bool {
    let Some(schema) = engine.strict.schema(collection) else {
        return false;
    };
    if schema
        .columns
        .iter()
        .any(|c| matches!(c.column_type, ColumnType::String | ColumnType::SparseVector))
    {
        return false;
    }
    engine
        .fts_state
        .manager
        .lock_or_recover()
        .current_declaration_record(collection)
        .declaration
        .is_none()
}
