// SPDX-License-Identifier: Apache-2.0

//! Build collection replacements from exactly one authoritative row source.

use super::{PAGE_BYTES, PAGE_RECORDS, ordinary::build_ordinary};
use crate::engine::fts::{
    FtsState, catalog::SearchDeclarationRecord, coordinator::TextMutationPermit,
    manager::CollectionReplacement,
};
use crate::engine::{
    crdt::CrdtEngine,
    document::history::ops::{document_version_page, is_bitemporal},
    strict::StrictEngine,
};
use crate::{error::LiteError, nodedb::lock_ext::LockExt, storage::engine::StorageEngine};
use nodedb_types::{Value, columnar::ColumnType};
use std::{collections::HashMap, sync::Mutex};

pub(crate) async fn build_collection_replacement<S: StorageEngine>(
    storage: &S,
    crdt: &Mutex<CrdtEngine>,
    strict: &StrictEngine<S>,
    fts: &FtsState,
    collection: &str,
    record: SearchDeclarationRecord,
    _permit: &TextMutationPermit,
) -> Result<CollectionReplacement, LiteError> {
    let mut candidate = fts
        .manager
        .lock_or_recover()
        .begin_replacement(collection, record)?;
    if strict
        .schema(collection)
        .is_some_and(|schema| schema.bitemporal)
    {
        super::strict_history::replay_strict_versions(strict, fts, collection, &mut candidate)
            .await?;
    } else if let Some(schema) = strict.schema(collection) {
        let mut cursor: Option<Vec<u8>> = None;
        loop {
            let page = strict
                .text_rows_page(collection, cursor.as_deref(), PAGE_RECORDS, PAGE_BYTES)
                .await?;
            if page.entries.is_empty() {
                break;
            }
            for (key, values) in page.entries {
                let id = crate::engine::index_integration::row_id(&schema.columns, &values);
                let fields: HashMap<String, Value> = schema
                    .columns
                    .iter()
                    .zip(values)
                    .filter(|(column, _)| column.column_type == ColumnType::String)
                    .map(|(column, value)| (column.name.clone(), value))
                    .collect();
                let surrogate = fts
                    .manager
                    .lock_or_recover()
                    .reserve_surrogate(collection, &id)?;
                candidate.index_document_fields(&id, surrogate, &fields)?;
                cursor = Some(key);
            }
        }
    } else if is_bitemporal(storage, collection).await? {
        replay_versions(storage, fts, collection, &mut candidate).await?;
    } else {
        build_ordinary(crdt, fts, collection, &mut candidate)?;
    }
    Ok(candidate)
}

/// Replay every stored version of a bitemporal document collection into
/// `candidate`, each at its own ordinal. The live text of each document is
/// its current version. Each earlier version enters the text history, so a
/// text search at a past cut reads the text of the body visible there.
async fn replay_versions<S: StorageEngine>(
    storage: &S,
    fts: &FtsState,
    collection: &str,
    candidate: &mut CollectionReplacement,
) -> Result<(), LiteError> {
    let mut cursor: Option<Vec<u8>> = None;
    loop {
        let page = document_version_page(
            storage,
            collection,
            cursor.as_deref(),
            PAGE_RECORDS,
            PAGE_BYTES,
        )
        .await?;
        let Some(last_key) = page.last_key else {
            return Ok(());
        };
        for version in page.versions {
            let surrogate = fts
                .manager
                .lock_or_recover()
                .reserve_surrogate(collection, &version.id)?;
            match &version.fields {
                Some(fields) => candidate.index_version(surrogate, fields, version.system_from)?,
                None => candidate.remove_version(surrogate, version.system_from)?,
            }
        }
        cursor = Some(last_key);
    }
}
