// SPDX-License-Identifier: Apache-2.0

//! Replay strict row intervals into a private text replacement.

use super::{PAGE_BYTES, PAGE_RECORDS};
use crate::engine::fts::{FtsState, manager::CollectionReplacement};
use crate::engine::index_integration::row_text_fields;
use crate::engine::strict::StrictEngine;
use crate::error::LiteError;
use crate::nodedb::lock_ext::LockExt;
use crate::storage::engine::StorageEngine;

pub(super) async fn replay_strict_versions<S: StorageEngine>(
    strict: &StrictEngine<S>,
    fts: &FtsState,
    collection: &str,
    candidate: &mut CollectionReplacement,
) -> Result<(), LiteError> {
    let schema = strict
        .schema(collection)
        .ok_or_else(|| LiteError::BadRequest {
            detail: format!("strict collection '{collection}' has no schema"),
        })?;
    let mut cursor = None;
    loop {
        let page = strict
            .text_versions_page(collection, cursor.as_deref(), PAGE_RECORDS, PAGE_BYTES)
            .await?;
        let Some(last_key) = page.last_key else {
            return Ok(());
        };
        for version in page.versions {
            let id = strict.storage_id_for_row(collection, &version.values)?;
            let surrogate = fts
                .manager
                .lock_or_recover()
                .reserve_surrogate(collection, &id)?;
            candidate.index_version(
                surrogate,
                &row_text_fields(&schema.columns, &version.values),
                version.system_from,
            )?;
            if version.system_to != i64::MAX {
                candidate.remove_version(surrogate, version.system_to)?;
            }
        }
        cursor = Some(last_key);
    }
}
