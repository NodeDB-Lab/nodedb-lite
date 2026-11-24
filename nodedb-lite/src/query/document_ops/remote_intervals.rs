// SPDX-License-Identifier: Apache-2.0
//! The valid interval each history version of a write takes.
//!
//! A local write names one interval for every row it versions. A change from
//! Origin names the stored interval of each row's version, because one
//! remote delta can write several rows with different intervals.

use std::collections::HashMap;

use nodedb_types::Namespace;

use crate::engine::document::history::key::latest_version_key;
use crate::engine::document::history::ops::VersionWrite;
use crate::engine::document::history::ops::read::versioned_get_current;
use crate::error::LiteError;
use crate::storage::engine::StorageEngine;

/// The stored valid interval `(valid_from_ms, valid_until_ms)` Origin named
/// for each row a remote change writes live, keyed by row id.
pub(crate) type RowIntervals = HashMap<String, (i64, i64)>;

/// The per-row intervals a remote change names on the wire, keyed by row id.
pub(crate) fn row_intervals(named: &[nodedb_types::sync::wire::RowValidInterval]) -> RowIntervals {
    named
        .iter()
        .map(|row| {
            (
                row.document_id.clone(),
                (row.valid_from_ms, row.valid_until_ms),
            )
        })
        .collect()
}

/// The valid interval each history version of a write takes.
#[derive(Debug, Clone, Copy)]
pub(crate) enum VersionIntervals<'a> {
    /// Every live version takes `[from_ms, until_ms)`. A tombstone takes
    /// `from_ms`.
    Uniform { from_ms: i64, until_ms: i64 },
    /// Each live version takes the interval Origin stored for its row. A
    /// tombstone carries no interval.
    PerRow(&'a RowIntervals),
}

impl VersionIntervals<'_> {
    /// The interval of the live version of row `id`.
    ///
    /// A remote change that writes a row live and names no interval for it
    /// is refused. Its interval is never read as all time.
    pub(crate) fn live(&self, collection: &str, id: &str) -> Result<(i64, i64), LiteError> {
        match self {
            Self::Uniform { from_ms, until_ms } => Ok((*from_ms, *until_ms)),
            Self::PerRow(named) => named.get(id).copied().ok_or_else(|| LiteError::BadRequest {
                detail: format!(
                    "a remote change of '{collection}' writes row '{id}' and names no valid \
                     interval for it. Origin names the stored interval of every row it writes"
                ),
            }),
        }
    }

    /// The valid instant a tombstone records.
    pub(crate) fn tombstone_from(&self) -> i64 {
        match self {
            Self::Uniform { from_ms, .. } => *from_ms,
            Self::PerRow(_) => i64::MIN,
        }
    }

    /// The rows of `unchanged_live` that still take a version: Origin moved
    /// their interval. Each row stays live, and the change leaves its body
    /// as it is.
    pub(crate) async fn moved_intervals<S: StorageEngine>(
        &self,
        storage: &S,
        collection: &str,
        unchanged_live: Vec<String>,
    ) -> Result<Vec<String>, LiteError> {
        let Self::PerRow(named) = self else {
            return Ok(Vec::new());
        };
        let mut moved = Vec::new();
        for id in unchanged_live {
            let Some(&interval) = named.get(&id) else {
                continue;
            };
            let current = versioned_get_current(storage, collection, &id)
                .await?
                .map(|version| (version.valid_from_ms, version.valid_until_ms));
            if current != Some(interval) {
                moved.push(id);
            }
        }
        Ok(moved)
    }
}

/// The history versions for rows `ids`, with `bodies` their encoded
/// postimages, each live one at its interval from `intervals`.
///
/// A present body appends a live version. An absent body appends a tombstone
/// only when the row has a current version to end.
pub(crate) async fn row_versions<'a, S: StorageEngine>(
    storage: &S,
    collection: &str,
    ids: &'a [String],
    bodies: &'a [Option<Vec<u8>>],
    intervals: VersionIntervals<'_>,
) -> Result<Vec<VersionWrite<'a>>, LiteError> {
    let mut versions = Vec::with_capacity(ids.len());
    for (id, body) in ids.iter().zip(bodies) {
        if let Some(body) = body {
            let (valid_from_ms, valid_until_ms) = intervals.live(collection, id)?;
            versions.push(VersionWrite::Live {
                doc_id: id,
                body,
                valid_from_ms,
                valid_until_ms,
            });
        } else if storage
            .get(
                Namespace::LatestVersion,
                &latest_version_key(collection, id),
            )
            .await?
            .is_some()
        {
            versions.push(VersionWrite::Tombstone {
                doc_id: id,
                valid_from_ms: intervals.tombstone_from(),
            });
        }
    }
    Ok(versions)
}
