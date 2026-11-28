// SPDX-License-Identifier: Apache-2.0

//! Write primitives: appending live versions and tombstones.

use nodedb_types::Namespace;

use crate::error::LiteError;
#[cfg(test)]
use crate::storage::engine::StorageEngine;
use crate::storage::engine::WriteOp;

use super::super::key::{format_sys_from, latest_version_key, versioned_doc_key};
use super::super::value::{VersionTag, encode_value};

/// One document version a write appends.
#[derive(Debug, Clone, Copy)]
pub enum VersionWrite<'a> {
    /// A live version holding the MessagePack `body`.
    Live {
        doc_id: &'a str,
        body: &'a [u8],
        valid_from_ms: i64,
        valid_until_ms: i64,
    },
    /// A delete that ends the open version.
    Tombstone { doc_id: &'a str, valid_from_ms: i64 },
}

/// Append `versions` of `collection`, each at the caller's ordinal
/// `system_from`, with no write admission.
///
/// Every version and its `LatestVersion` pointer change commit in one
/// storage batch. A live version sets the pointer. A tombstone removes it,
/// so [`versioned_get_current`](super::read::versioned_get_current) answers
/// in O(1). A fixture for tests that lay out history at chosen ordinals.
/// Document writes build the same encodings with [`version_write_ops`]
/// inside their own admitted batch.
#[cfg(test)]
pub(crate) async fn write_versions<S: StorageEngine>(
    storage: &S,
    collection: &str,
    system_from: i64,
    versions: &[VersionWrite<'_>],
) -> Result<(), LiteError> {
    let ops = version_write_ops(collection, system_from, versions)?;
    if ops.is_empty() {
        return Ok(());
    }
    storage.batch_write(&ops).await
}

/// Build existing history encodings for inclusion in a larger atomic batch.
pub(crate) fn version_write_ops(
    collection: &str,
    system_from: i64,
    versions: &[VersionWrite<'_>],
) -> Result<Vec<WriteOp>, LiteError> {
    let mut ops = Vec::with_capacity(versions.len() * 2);
    for version in versions {
        match *version {
            VersionWrite::Live {
                doc_id,
                body,
                valid_from_ms,
                valid_until_ms,
            } => {
                ops.push(WriteOp::Put {
                    ns: Namespace::DocumentHistory,
                    key: versioned_doc_key(collection, doc_id, system_from)?,
                    value: encode_value(VersionTag::Live, valid_from_ms, valid_until_ms, body),
                });
                ops.push(WriteOp::Put {
                    ns: Namespace::LatestVersion,
                    key: latest_version_key(collection, doc_id),
                    value: format_sys_from(system_from).into_bytes(),
                });
            }
            VersionWrite::Tombstone {
                doc_id,
                valid_from_ms,
            } => {
                ops.push(WriteOp::Put {
                    ns: Namespace::DocumentHistory,
                    key: versioned_doc_key(collection, doc_id, system_from)?,
                    value: encode_value(VersionTag::Tombstone, valid_from_ms, i64::MAX, &[]),
                });
                ops.push(WriteOp::Delete {
                    ns: Namespace::LatestVersion,
                    key: latest_version_key(collection, doc_id),
                });
            }
        }
    }
    Ok(ops)
}

/// Append a new `LIVE` version for `(collection, doc_id)` at `system_from`.
///
/// - `system_from` is a system-time ordinal in nanoseconds.
/// - `valid_from_ms` defaults to the millisecond of `system_from` when `None`.
/// - `valid_until_ms` defaults to `i64::MAX` (open / still-current) when `None`.
///
/// The version commits through [`write_versions`]. A test fixture.
#[cfg(test)]
pub(crate) async fn versioned_put<S: StorageEngine>(
    storage: &S,
    collection: &str,
    doc_id: &str,
    body: &[u8],
    system_from: i64,
    valid_from_ms: Option<i64>,
    valid_until_ms: Option<i64>,
) -> Result<(), LiteError> {
    let version = VersionWrite::Live {
        doc_id,
        body,
        valid_from_ms: valid_from_ms.unwrap_or(nodedb_types::ordinal_to_ms(system_from)),
        valid_until_ms: valid_until_ms.unwrap_or(i64::MAX),
    };
    write_versions(storage, collection, system_from, &[version]).await
}

/// Append a `TOMBSTONE` version at `system_from`, closing the open version.
///
/// Writing a tombstone marks the document as deleted in system time from
/// the ordinal `system_from` onward. The body is left empty.
///
/// `valid_from_ms` defaults to the millisecond of `system_from` when `None`.
///
/// The version commits through [`write_versions`], which removes the
/// `LatestVersion` pointer in the same batch. A test fixture.
#[cfg(test)]
pub(crate) async fn versioned_tombstone<S: StorageEngine>(
    storage: &S,
    collection: &str,
    doc_id: &str,
    system_from: i64,
    valid_from_ms: Option<i64>,
) -> Result<(), LiteError> {
    let version = VersionWrite::Tombstone {
        doc_id,
        valid_from_ms: valid_from_ms.unwrap_or(nodedb_types::ordinal_to_ms(system_from)),
    };
    write_versions(storage, collection, system_from, &[version]).await
}
