// SPDX-License-Identifier: Apache-2.0

//! Per-index metadata and scoped posting reconstruction.

use std::collections::{HashMap, HashSet};

use nodedb_fts::IndexScope;
use nodedb_fts::backend::FtsBackend;
use nodedb_types::Surrogate;
use nodedb_types::error::NodeDbResult;

use super::format::{DB, META_SUBKEYS, SerPosting, TID, doclens_key, meta_key, ser_to_compact};
use super::keys::invalid;
use super::payload;
use crate::engine::fts::{LiteFtsIndex, key::FtsIndexKey};
use crate::storage::engine::StorageEngine;
use nodedb_types::Namespace;

pub(super) fn doc_lengths(key: &[u8], bytes: &[u8]) -> NodeDbResult<Vec<(u32, u32)>> {
    let pairs: Vec<(u32, u32)> = payload::decode(key, bytes)?;
    let mut previous = 0;
    for &(surrogate, _) in &pairs {
        if surrogate <= previous || surrogate == u32::MAX {
            return Err(invalid(
                key,
                "document-length surrogates are not strictly ordered indexable IDs",
            ));
        }
        previous = surrogate;
    }
    Ok(pairs)
}

pub(super) async fn load_metadata<S: StorageEngine>(
    storage: &S,
    identity: &FtsIndexKey,
    index: &LiteFtsIndex,
    surrogates: &HashMap<u32, String>,
    next_surrogate: u32,
) -> NodeDbResult<HashSet<u32>> {
    let mut required_postings = HashSet::new();
    let key = doclens_key(identity)?;
    let bytes = storage
        .get(Namespace::Fts, &key)
        .await?
        .ok_or_else(|| invalid(&key, "listed index has no document-length record"))?;
    for (surrogate, length) in doc_lengths(&key, &bytes)? {
        if !surrogates.contains_key(&surrogate) {
            return Err(invalid(&key, format!("unknown surrogate {surrogate}")));
        }
        if length != 0 {
            required_postings.insert(surrogate);
        }
        index
            .backend()
            .write_doc_length(DB, TID, identity.scope(), Surrogate(surrogate), length)
            .map_err(|error| invalid(&key, error))?;
        index
            .backend()
            .increment_stats(DB, TID, identity.scope(), length)
            .map_err(|error| invalid(&key, error))?;
        index
            .memtable()
            .record_doc(DB, TID, identity.scope(), Surrogate(surrogate), length);
    }
    for &subkey in META_SUBKEYS {
        let key = meta_key(identity, subkey)?;
        if let Some(bytes) = storage.get(Namespace::Fts, &key).await? {
            payload::metadata(&key, subkey, &bytes)?;
            if subkey == "fieldnorms" && bytes.len() > next_surrogate as usize {
                return Err(invalid(&key, "fieldnorm array exceeds assigned surrogates"));
            }
            let scope = if subkey == "fieldnorms" {
                identity.scope()
            } else {
                IndexScope::document(identity.collection())
            };
            index
                .backend()
                .write_meta(DB, TID, scope, subkey, &bytes)
                .map_err(|error| invalid(&key, error))?;
        }
    }
    Ok(required_postings)
}

pub(super) fn restore_postings(
    raw_key: &[u8],
    identity: &FtsIndexKey,
    term: &str,
    values: Vec<SerPosting>,
    index: Option<&LiteFtsIndex>,
    mut required_postings: Option<&mut HashSet<u32>>,
) -> NodeDbResult<()> {
    if term.is_empty() {
        return Err(invalid(raw_key, "posting term is empty"));
    }
    payload::postings(raw_key, &values, |posting| {
        if let Some(index) = index {
            let length = index
                .backend()
                .read_doc_length(DB, TID, identity.scope(), Surrogate(posting.0))
                .map_err(|error| invalid(raw_key, error))?
                .ok_or_else(|| {
                    invalid(
                        raw_key,
                        format!("posting surrogate {} has no document length", posting.0),
                    )
                })?;
            if posting.1 > length || posting.3.last().is_some_and(|&position| position >= length) {
                return Err(invalid(
                    raw_key,
                    "posting frequency or position exceeds document length",
                ));
            }
        }
        Ok(())
    })?;
    if let Some(index) = index {
        for posting in values {
            if let Some(required) = required_postings.as_mut() {
                required.remove(&posting.0);
            }
            index
                .memtable()
                .insert(DB, TID, identity.scope(), term, ser_to_compact(posting));
        }
    }
    Ok(())
}
