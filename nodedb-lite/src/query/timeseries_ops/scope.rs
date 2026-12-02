// SPDX-License-Identifier: Apache-2.0
//! The bitemporal scope of a timeseries read.
//!
//! The Lite timeseries engine records no system time and no valid time per
//! sample. It holds one current version of each series and no history, so
//! every read at a cut answers `Unsupported`. `Pinned` and `TxnSnapshot` are
//! cluster and transaction cuts Lite never serves.

use nodedb_types::SystemTimeScope;

use crate::error::LiteError;

/// Refuse every system-time scope but `Current` on `op` over `collection`.
pub(crate) fn require_current(
    op: &str,
    collection: &str,
    scope: SystemTimeScope,
) -> Result<(), LiteError> {
    match scope {
        SystemTimeScope::Current => Ok(()),
        SystemTimeScope::AsOf(_) | SystemTimeScope::AllVersions => Err(LiteError::Unsupported {
            detail: format!(
                "{op} on '{collection}' at {scope:?}: the Lite timeseries engine records no \
                 system time per sample, so it holds no history to read"
            ),
        }),
        SystemTimeScope::Pinned { .. } | SystemTimeScope::TxnSnapshot { .. } => {
            Err(LiteError::Unsupported {
                detail: format!("{op} on '{collection}': a {scope:?} cut is not supported in Lite"),
            })
        }
    }
}

/// Refuse a valid-time point on `op` over `collection`.
pub(crate) fn require_no_valid_time(
    op: &str,
    collection: &str,
    valid_at_ms: Option<i64>,
) -> Result<(), LiteError> {
    match valid_at_ms {
        None => Ok(()),
        Some(at) => Err(LiteError::Unsupported {
            detail: format!(
                "{op} on '{collection}' at valid time {at}: the Lite timeseries engine records \
                 no valid time per sample"
            ),
        }),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_the_current_scope_reads() {
        assert!(require_current("op", "m", SystemTimeScope::Current).is_ok());
        let cuts = [
            SystemTimeScope::AsOf(5),
            SystemTimeScope::AllVersions,
            SystemTimeScope::Pinned {
                ordinal: 5,
                cut_marker: 0,
            },
            SystemTimeScope::TxnSnapshot {
                ordinal: 5,
                cut_marker: 0,
            },
        ];
        for cut in cuts {
            assert!(matches!(
                require_current("op", "m", cut),
                Err(LiteError::Unsupported { .. })
            ));
        }
    }

    #[test]
    fn a_valid_time_point_is_refused() {
        assert!(require_no_valid_time("op", "m", None).is_ok());
        assert!(matches!(
            require_no_valid_time("op", "m", Some(5)),
            Err(LiteError::Unsupported { .. })
        ));
    }
}
