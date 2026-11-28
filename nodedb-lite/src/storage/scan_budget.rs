// SPDX-License-Identifier: Apache-2.0

//! Scan result types and prefix-scan budget checks.

use crate::error::LiteError;

/// Key-value pair returned by scan operations (`scan_prefix`, `scan_range`).
///
/// First element is the key (without namespace prefix), second is the value.
/// Defined here (not in `nodedb-types`) because it's specific to the
/// `StorageEngine` trait's scan interface.
pub type KvPair = (Vec<u8>, Vec<u8>);

/// The budget that excludes the next matching record.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PrefixScanLimit {
    Records,
    Bytes,
}

/// Prefix records and the budget that excludes the next record.
#[derive(Debug, Default)]
pub struct PrefixScan {
    pub entries: Vec<KvPair>,
    pub limit: Option<PrefixScanLimit>,
}

pub(crate) fn check_prefix_cursor(
    prefix: &[u8],
    after_key: Option<&[u8]>,
) -> Result<(), LiteError> {
    if after_key.is_some_and(|key| !key.starts_with(prefix)) {
        return Err(LiteError::BadRequest {
            detail: format!(
                "scan cursor {after_key:?} excludes prefix {prefix:?}: use a matching cursor"
            ),
        });
    }
    Ok(())
}

pub(crate) fn prefix_scan_budget_error(
    prefix: &[u8],
    after_key: Option<&[u8]>,
    max_bytes: usize,
) -> LiteError {
    LiteError::Backpressure {
        detail: format!(
            "scan row after {after_key:?} under prefix {prefix:?} exceeds {max_bytes} key-plus-value bytes: increase the byte budget"
        ),
    }
}
