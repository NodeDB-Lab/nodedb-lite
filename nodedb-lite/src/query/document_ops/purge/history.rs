// SPDX-License-Identifier: Apache-2.0
//! The bitemporal history rows of one schemaless document.

use nodedb_types::Namespace;

use crate::engine::document::history::key::{doc_prefix, latest_version_key};
use crate::error::LiteError;
use crate::storage::engine::{StorageEngine, WriteOp};

/// The deletes of every stored history version of document `id` of
/// `collection`, and of its latest-version pointer.
///
/// Returns the deletes and the count of versions they remove.
pub(super) async fn document_history_deletes<S: StorageEngine>(
    storage: &S,
    collection: &str,
    id: &str,
) -> Result<(Vec<WriteOp>, u64), LiteError> {
    let versions = storage
        .scan_prefix(Namespace::DocumentHistory, &doc_prefix(collection, id))
        .await?;
    let count = u64::try_from(versions.len()).unwrap_or(u64::MAX);
    let mut writes: Vec<WriteOp> = versions
        .into_iter()
        .map(|(key, _)| WriteOp::Delete {
            ns: Namespace::DocumentHistory,
            key,
        })
        .collect();
    let latest = latest_version_key(collection, id);
    if storage
        .get(Namespace::LatestVersion, &latest)
        .await?
        .is_some()
    {
        writes.push(WriteOp::Delete {
            ns: Namespace::LatestVersion,
            key: latest,
        });
    }
    Ok((writes, count))
}
