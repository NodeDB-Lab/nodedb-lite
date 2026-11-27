// SPDX-License-Identifier: Apache-2.0

//! `FtsIndexDoc` / `FtsDeleteDoc`: index frames keyed by an Origin surrogate.

use std::sync::Arc;

use nodedb_types::Surrogate;
use nodedb_types::result::QueryResult;

use crate::engine::fts::coordinator::TextMutationPermit;
use crate::engine::fts::manager::TextStamp;
use crate::engine::fts::{FtsCollectionManager, FtsState};
use crate::error::LiteError;
use crate::query::engine::LiteQueryEngine;
use crate::runtime::next_system_ordinal;
use crate::storage::engine::StorageEngine;

use super::super::adapter::LitePhysicalFut;

fn affected(rows_affected: u64) -> QueryResult {
    QueryResult {
        columns: vec![],
        rows: vec![],
        rows_affected,
        command: None,
    }
}

/// `TextOp::FtsIndexDoc`: index the document's text into the
/// whole-document index. The text is every field's text joined in
/// field-name order. Empty `fields`, or fields with no text, remove the
/// document. The write is Origin-sourced and is never staged for sync.
pub(super) fn fts_index_doc<'a, S: StorageEngine + 'a>(
    engine: &'a LiteQueryEngine<S>,
    permit: Option<&'a TextMutationPermit>,
    collection: &str,
    surrogate: Surrogate,
    fields: &[(String, String)],
) -> LitePhysicalFut<'a> {
    let document = nodedb_fts::DocumentText::from_fields(fields.iter().cloned());
    if document.is_empty() {
        return fts_delete_doc(engine, permit, collection, Some(surrogate));
    }
    let collection = collection.to_owned();
    let text = document.whole();
    let fts_state = Arc::clone(&engine.fts_state);
    Box::pin(async move {
        under_permit(&fts_state, permit, |permit| {
            index_admitted(&fts_state, permit, &collection, surrogate, &text)
        })
        .await
    })
}

/// [`fts_index_doc`] under `permit`.
fn index_admitted(
    fts_state: &FtsState,
    permit: &TextMutationPermit,
    collection: &str,
    surrogate: Surrogate,
    text: &str,
) -> Result<QueryResult, LiteError> {
    // On Lite the surrogate space is internal to FtsCollectionManager.
    // We use `text` as the string doc_id (stable across frames for the
    // same document). We also register the Origin surrogate → Lite doc_id
    // mapping so FtsDeleteDoc can resolve it precisely.
    let mut mgr = fts_state
        .manager
        .lock()
        .map_err(|_| LiteError::LockPoisoned)?;
    refuse_declared(&mgr, collection)?;
    // The frame stores no document version, so its text keeps no history.
    let stamp = TextStamp::transient(next_system_ordinal(permit.ordinal_admission()));
    mgr.index_document_at(collection, text, text, stamp)?;
    mgr.register_origin_surrogate(surrogate, text);
    // The frame came from Origin: nothing is staged, so nothing echoes back.
    Ok(affected(1))
}

/// `TextOp::FtsDeleteDoc`: remove the document an Origin surrogate names.
/// No surrogate removes nothing.
pub(super) fn fts_delete_doc<'a, S: StorageEngine + 'a>(
    engine: &'a LiteQueryEngine<S>,
    permit: Option<&'a TextMutationPermit>,
    collection: &str,
    surrogate: Option<Surrogate>,
) -> LitePhysicalFut<'a> {
    let Some(surrogate) = surrogate else {
        return Box::pin(async { Ok(affected(0)) });
    };
    let collection = collection.to_owned();
    let fts_state = Arc::clone(&engine.fts_state);
    Box::pin(async move {
        under_permit(&fts_state, permit, |permit| {
            delete_admitted(&fts_state, permit, &collection, surrogate)
        })
        .await
    })
}

/// [`fts_delete_doc`] under `permit`.
fn delete_admitted(
    fts_state: &FtsState,
    permit: &TextMutationPermit,
    collection: &str,
    surrogate: Surrogate,
) -> Result<QueryResult, LiteError> {
    let mut mgr = fts_state
        .manager
        .lock()
        .map_err(|_| LiteError::LockPoisoned)?;
    refuse_declared(&mgr, collection)?;
    // The frame stores no document version, so its text keeps no history.
    let stamp = TextStamp::transient(next_system_ordinal(permit.ordinal_admission()));
    let removed_doc_id = mgr.remove_by_origin_surrogate(collection, surrogate, stamp)?;
    // The frame came from Origin: nothing is staged, so nothing echoes back.
    Ok(affected(u64::from(removed_doc_id.is_some())))
}

/// Refuse an unstructured text frame on a collection with a SEARCH INDEX.
fn refuse_declared(mgr: &FtsCollectionManager, collection: &str) -> Result<(), LiteError> {
    if mgr.declaration_for(collection).is_some() {
        return Err(LiteError::Unsupported {
            detail: format!(
                "unstructured text mutation on '{collection}' retains an active SEARCH INDEX: use source document writes or DROP SEARCH INDEX first"
            ),
        });
    }
    Ok(())
}

/// Run `write` under `permit`, or under a fresh admission when there is none.
async fn under_permit(
    fts_state: &Arc<FtsState>,
    permit: Option<&TextMutationPermit>,
    write: impl FnOnce(&TextMutationPermit) -> Result<QueryResult, LiteError>,
) -> Result<QueryResult, LiteError> {
    match permit {
        Some(permit) => write(permit),
        None => {
            let guard = fts_state.admit_mutation().await?;
            let result = write(guard.permit());
            guard.finish(result)
        }
    }
}
