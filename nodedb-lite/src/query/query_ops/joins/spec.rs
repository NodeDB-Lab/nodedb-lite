// SPDX-License-Identifier: Apache-2.0
//! Parameter structs shared by the hash, broadcast, and inline-hash join executors.

use nodedb_physical::physical_plan::query::JoinProjection;

/// A join input read from a named collection.
pub struct CollectionSide<'a> {
    pub collection: &'a str,
    pub alias: Option<&'a str>,
}

/// Join behavior shared by hash, broadcast, and inline-hash execution.
#[derive(Default)]
pub struct JoinSpec<'a> {
    /// `(left_key, right_key)` equality pairs.
    pub on: &'a [(String, String)],
    pub join_type: &'a str,
    /// Row cap on the join output. `0` means unlimited.
    pub limit: usize,
    pub projection: &'a [JoinProjection],
    /// ON predicate evaluated before accepted-match tracking.
    pub residual: Option<&'a nodedb_query::scan_filter::ScanFilter>,
    pub left_columns: &'a [String],
    pub right_columns: &'a [String],
    pub sql_limit: Option<usize>,
    /// Msgpack-encoded WHERE filters evaluated before the output cap.
    pub post_filters: &'a [u8],
}

impl JoinSpec<'_> {
    /// Left and right key columns split out of `on`.
    pub(super) fn split_keys(&self) -> (Vec<String>, Vec<String>) {
        let left = self.on.iter().map(|(l, _)| l.clone()).collect();
        let right = self.on.iter().map(|(_, r)| r.clone()).collect();
        (left, right)
    }

    /// `limit` with `0` mapped to `usize::MAX`.
    pub(super) fn effective_limit(&self) -> usize {
        if let Some(limit) = self.sql_limit {
            limit
        } else if self.limit == 0 {
            usize::MAX
        } else {
            self.limit
        }
    }
}
