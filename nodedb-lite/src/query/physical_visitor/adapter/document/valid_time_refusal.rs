// SPDX-License-Identifier: Apache-2.0
//! Refusal of a document write that carries a valid time.

use crate::error::LiteError;

/// Refuse a document write `op` on `collection` that `carries` a valid
/// time. Lite's document mutations carry no valid interval.
pub(super) fn refuse_valid_time(
    op: &str,
    collection: &str,
    carries: bool,
) -> Result<(), LiteError> {
    if !carries {
        return Ok(());
    }
    Err(LiteError::Unsupported {
        detail: format!(
            "{op} on '{collection}' sets _ts_valid_from or _ts_valid_until: Lite does not \
             support valid time on a SQL document write"
        ),
    })
}
