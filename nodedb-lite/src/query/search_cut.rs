// SPDX-License-Identifier: Apache-2.0
//! The system-time cut of an index search: vector, sparse, or spatial.
//!
//! A current search reads the live index. A search at `AS OF SYSTEM TIME`
//! ranks the index entry of each row visible at the cut and reads each
//! candidate's body at the same cut. Lite keeps index history for every
//! collection, but bodies at a cut only for a bitemporal schemaless or
//! strict document collection. A search reads one state, so
//! `AS OF SYSTEM TIME NULL` is no search input, as on Origin.

use std::collections::HashMap;

use nodedb_sql::temporal::{TemporalScope, ValidTime};
use nodedb_types::SystemTimeScope;
use nodedb_types::value::Value;

#[cfg(feature = "columnar")]
use crate::engine::columnar::ColumnarEngine;
use crate::engine::document::history::ops::{is_bitemporal, versioned_get_as_of};
use crate::engine::strict::StrictEngine;
use crate::error::LiteError;
use crate::query::document_ops::history_reads::body_object;
use crate::query::engine::LiteQueryEngine;
use crate::storage::engine::StorageEngine;

/// The system time a search of `collection` reads at, checked at plan time
/// as Origin plans it. A valid-time qualifier and `AS OF SYSTEM TIME NULL`
/// fail the plan: an index holds no valid time, and a search reads one
/// state. `what` names the search in the error text.
pub(crate) fn search_system_time(
    temporal: &TemporalScope,
    collection: &str,
    what: &str,
) -> Result<SystemTimeScope, LiteError> {
    if !matches!(temporal.valid_time, ValidTime::Any) {
        return Err(LiteError::Query(format!(
            "{what} on '{collection}' cannot read AS OF VALID TIME: the index holds no \
             valid time; filter the valid-time columns in WHERE"
        )));
    }
    match temporal.system_time {
        SystemTimeScope::AllVersions => Err(all_versions(collection, what)),
        scope => Ok(scope),
    }
}

/// The ordinal a search of `collection` at `scope` reads at. `None` reads
/// the current state.
///
/// `AsOf(ms)` reads at the last ordinal of `ms` on a bitemporal schemaless
/// or strict document collection. Any other collection answers
/// `LiteError::Unsupported`: a plain one keeps no history, and Lite reads no
/// columnar body at a cut. `Pinned` and `TxnSnapshot` answer
/// `LiteError::Unsupported`. `AllVersions` answers `LiteError::BadRequest`.
pub(crate) async fn search_cut<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    what: &str,
    collection: &str,
    scope: SystemTimeScope,
) -> Result<Option<i64>, LiteError> {
    match scope {
        SystemTimeScope::Current => Ok(None),
        SystemTimeScope::AllVersions => Err(all_versions(collection, what)),
        SystemTimeScope::Pinned { .. } | SystemTimeScope::TxnSnapshot { .. } => {
            Err(LiteError::Unsupported {
                detail: format!(
                    "{what} on '{collection}' at {scope:?}: Lite pins no statement cut and \
                     keeps no transaction snapshot"
                ),
            })
        }
        SystemTimeScope::AsOf(_) => {
            let strict_bitemporal = engine
                .strict
                .schema(collection)
                .is_some_and(|s| s.bitemporal);
            if strict_bitemporal || is_bitemporal(&*engine.storage, collection).await? {
                return Ok(scope.as_of_ordinal());
            }
            #[cfg(feature = "columnar")]
            let is_col_bt = engine.columnar.is_bitemporal(collection)?;
            #[cfg(not(feature = "columnar"))]
            let is_col_bt = false;
            let detail = if is_col_bt {
                format!(
                    "{what} on '{collection}' at {scope:?}: Lite reads no columnar row body \
                     at a cut for an index search"
                )
            } else {
                format!(
                    "{what} on '{collection}' at {scope:?}: the collection is not \
                     bitemporal, so Lite keeps no history for it; create it \
                     WITH (bitemporal=true) to keep its history"
                )
            };
            Err(LiteError::Unsupported { detail })
        }
    }
}

/// Whether `collection` keeps its whole history: a bitemporal schemaless,
/// strict, or columnar collection. The version purge keeps every version
/// of such a collection's index entries.
#[cfg(feature = "columnar")]
pub(crate) async fn collection_is_bitemporal<S: StorageEngine>(
    storage: &S,
    strict: &StrictEngine<S>,
    columnar: &ColumnarEngine<S>,
    collection: &str,
) -> Result<bool, LiteError> {
    Ok(is_bitemporal(storage, collection).await?
        || strict.schema(collection).is_some_and(|s| s.bitemporal)
        || columnar.is_bitemporal(collection)?)
}

#[cfg(not(feature = "columnar"))]
pub(crate) async fn collection_is_bitemporal<S: StorageEngine>(
    storage: &S,
    strict: &StrictEngine<S>,
    collection: &str,
) -> Result<bool, LiteError> {
    Ok(is_bitemporal(storage, collection).await?
        || strict.schema(collection).is_some_and(|s| s.bitemporal))
}

/// The fields of document `doc_id` of `collection` visible at ordinal `at`.
/// `None` when no live version is visible there.
///
/// A strict collection of `strict` reads its row history, with `doc_id`
/// addressed by its internal storage identity. The fields are the schema columns. With no
/// strict engine, every collection reads as schemaless.
pub(crate) async fn body_at<S: StorageEngine>(
    storage: &S,
    strict: Option<&StrictEngine<S>>,
    collection: &str,
    doc_id: &str,
    at: i64,
) -> Result<Option<HashMap<String, Value>>, LiteError> {
    if let Some((strict, schema)) =
        strict.and_then(|engine| engine.schema(collection).map(|schema| (engine, schema)))
    {
        let row = strict.get_at_by_doc_id(collection, doc_id, at).await?;
        return Ok(row.map(|values| {
            schema
                .columns
                .iter()
                .map(|c| c.name.clone())
                .zip(values)
                .collect()
        }));
    }
    match versioned_get_as_of(storage, collection, doc_id, at, None).await? {
        Some(version) => body_object(collection, &version.body).map(Some),
        None => Ok(None),
    }
}

fn all_versions(collection: &str, what: &str) -> LiteError {
    LiteError::BadRequest {
        detail: format!(
            "{what} on '{collection}' cannot read AS OF SYSTEM TIME NULL: a search reads \
             one state of the collection; name a system time"
        ),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn plan_time_refuses_valid_time_and_every_version() {
        let valid = TemporalScope {
            system_time: SystemTimeScope::Current,
            valid_time: ValidTime::At(1),
        };
        assert!(matches!(
            search_system_time(&valid, "c", "vector search"),
            Err(LiteError::Query(_))
        ));
        let all = TemporalScope {
            system_time: SystemTimeScope::AllVersions,
            valid_time: ValidTime::Any,
        };
        assert!(matches!(
            search_system_time(&all, "c", "vector search"),
            Err(LiteError::BadRequest { .. })
        ));
        let at = TemporalScope {
            system_time: SystemTimeScope::AsOf(5),
            valid_time: ValidTime::Any,
        };
        assert_eq!(
            search_system_time(&at, "c", "vector search").ok(),
            Some(SystemTimeScope::AsOf(5))
        );
    }
}
