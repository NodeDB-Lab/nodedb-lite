// SPDX-License-Identifier: Apache-2.0
//! The version cut a Lite read selects for a `SystemTimeScope`.
//!
//! Every read that carries a system-time scope maps it to a cut here, so
//! each engine accepts and refuses the same scopes.

use nodedb_columnar::VersionCut;
use nodedb_types::SystemTimeScope;

use crate::error::LiteError;

/// The version cut a read of `collection` at `scope` selects.
///
/// `engine` names the engine in the error text. `Current` reads the newest
/// version of each key. On a bitemporal collection, `AsOf(ms)` reads at the
/// last ordinal of `ms`, and `AllVersions` reads every retained version. A
/// temporal scope on a collection that is not bitemporal answers
/// `LiteError::Unsupported`. `Pinned` and `TxnSnapshot` answer
/// `LiteError::Unsupported`: Lite pins no statement cut and keeps no
/// transaction snapshot.
pub(crate) fn read_cut(
    engine: &str,
    collection: &str,
    scope: SystemTimeScope,
    bitemporal: bool,
) -> Result<VersionCut, LiteError> {
    match scope {
        SystemTimeScope::Current => Ok(VersionCut::Current),
        SystemTimeScope::Pinned { .. } | SystemTimeScope::TxnSnapshot { .. } => {
            Err(LiteError::Unsupported {
                detail: format!(
                    "{engine} read of '{collection}' at {scope:?}: Lite pins no statement \
                     cut and keeps no transaction snapshot"
                ),
            })
        }
        SystemTimeScope::AsOf(_) | SystemTimeScope::AllVersions => {
            if !bitemporal {
                return Err(LiteError::Unsupported {
                    detail: format!(
                        "{engine} read of '{collection}' at {scope:?}: the collection is \
                         not bitemporal, so Lite keeps no history for it; create it \
                         WITH (bitemporal=true) to keep its history"
                    ),
                });
            }
            Ok(VersionCut::of_scope(scope))
        }
    }
}

/// The cut of a KV read. KV keeps no history, so only `Current` passes.
pub(crate) fn kv_read_cut(name: &str, scope: SystemTimeScope) -> Result<(), LiteError> {
    read_cut("kv", name, scope, false).map(|_| ())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn current_passes_on_every_collection() {
        let plain = read_cut("document", "c", SystemTimeScope::Current, false);
        assert!(matches!(plain, Ok(VersionCut::Current)));
        let bitemporal = read_cut("document", "c", SystemTimeScope::Current, true);
        assert!(matches!(bitemporal, Ok(VersionCut::Current)));
    }

    #[test]
    fn a_temporal_scope_passes_on_a_bitemporal_collection() {
        let at = read_cut("document", "c", SystemTimeScope::AsOf(42), true);
        assert!(matches!(at, Ok(VersionCut::At(o)) if o == 42 * 1_000_000 + 999_999));
        let all = read_cut("document", "c", SystemTimeScope::AllVersions, true);
        assert!(matches!(all, Ok(VersionCut::All)));
    }

    #[test]
    fn a_temporal_scope_on_a_plain_collection_is_unsupported() {
        for scope in [SystemTimeScope::AsOf(42), SystemTimeScope::AllVersions] {
            let err = read_cut("document", "plain", scope, false).expect_err("refused");
            assert!(
                matches!(&err, LiteError::Unsupported { detail } if detail.contains("'plain'")),
                "{err}"
            );
        }
    }

    #[test]
    fn a_pinned_or_snapshot_scope_is_unsupported() {
        let pinned = SystemTimeScope::Pinned {
            ordinal: 7,
            cut_marker: 0,
        };
        let snapshot = SystemTimeScope::TxnSnapshot {
            ordinal: 7,
            cut_marker: 0,
        };
        for scope in [pinned, snapshot] {
            let err = read_cut("columnar", "c", scope, true).expect_err("refused");
            assert!(matches!(err, LiteError::Unsupported { .. }), "{err}");
        }
    }

    #[test]
    fn kv_refuses_as_of() {
        assert!(kv_read_cut("k", SystemTimeScope::Current).is_ok());
        let err = kv_read_cut("k", SystemTimeScope::AsOf(1)).expect_err("refused");
        assert!(matches!(err, LiteError::Unsupported { .. }), "{err}");
    }
}
