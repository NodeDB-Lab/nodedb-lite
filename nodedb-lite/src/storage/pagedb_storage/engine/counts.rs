// SPDX-License-Identifier: Apache-2.0

//! Snapshot namespace counts without loading stored values.

use nodedb_types::Namespace;
use pagedb::{ReadTxn, vfs::Vfs};

use super::reader::ReadSlot;
use crate::error::LiteError;
use crate::storage::pagedb_storage::keys::{ns_end, prefix_key};
use crate::storage::pagedb_storage::types::PagedbStorage;

const PAGE_SIZE: usize = 256;

impl<V: Vfs + Clone + 'static> PagedbStorage<V> {
    pub(super) async fn count_rows(&self, ns: Namespace) -> Result<u64, LiteError> {
        let mut slot = ReadSlot::default();
        let txn = self.row_reader(&mut slot).await?;
        count_snapshot(txn, ns).await
    }
}

/// The number of rows in `ns`, read through `txn`.
pub(super) async fn count_snapshot<V: Vfs + Clone>(
    txn: &ReadTxn<'_, V>,
    ns: Namespace,
) -> Result<u64, LiteError> {
    let mut start = prefix_key(ns, &[]);
    let end = ns_end(ns);
    let mut count = 0u64;
    loop {
        let keys = txn
            .scan_keys(Some(&start), Some(&end), PAGE_SIZE)
            .await
            .map_err(LiteError::from)?;
        let Some(last) = keys.last() else {
            return Ok(count);
        };
        if last < &start || last >= &end {
            return Err(LiteError::Corrupted {
                detail: format!(
                    "namespace {ns:?} count returned key {last:02X?} outside [{start:02X?}, {end:02X?}): restore a valid backup"
                ),
            });
        }
        let page_count = u64::try_from(keys.len()).map_err(|_| count_overflow(ns, count))?;
        count = count
            .checked_add(page_count)
            .ok_or_else(|| count_overflow(ns, count))?;
        if keys.len() < PAGE_SIZE {
            return Ok(count);
        }
        start.clone_from(last);
        start.push(0);
    }
}

fn count_overflow(ns: Namespace, count: u64) -> LiteError {
    LiteError::Storage {
        detail: format!(
            "namespace {ns:?} row count exceeds u64 after {count} rows: scan smaller key ranges"
        ),
    }
}

#[cfg(test)]
#[path = "counts_tests.rs"]
mod tests;
