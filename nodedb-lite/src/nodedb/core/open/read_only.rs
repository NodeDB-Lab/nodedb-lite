// SPDX-License-Identifier: Apache-2.0

//! The access an open takes, and how a read-only open reports a write.

use nodedb_types::error::{ErrorCode, NodeDbError, NodeDbResult};

use crate::config::{LiteConfig, OpenMode};
use crate::error::LiteError;
use crate::storage::access::StoreAccess;
use crate::storage::corruption::CorruptionPolicy;
use crate::storage::engine::StorageEngine;

/// The access an open over `storage` takes, and the config it runs with.
///
/// The storage decides. A read-only storage opens read-only whatever
/// `config.open_mode` says. That open runs local-only, never discards a
/// damaged store, and starts no background task. A config that asks for a
/// read-only open over a writable storage is refused: the storage would
/// still accept writes from paths outside this database.
pub(super) fn settle_access<S: StorageEngine>(
    storage: &S,
    config: LiteConfig,
) -> NodeDbResult<(StoreAccess, LiteConfig)> {
    match (storage.access(), config.open_mode) {
        (StoreAccess::ReadOnly, _) => Ok((
            StoreAccess::ReadOnly,
            LiteConfig {
                sync_enabled: false,
                corruption_policy: CorruptionPolicy::FailClosed,
                auto_flush_ms: 0,
                auto_compact_ms: 0,
                open_mode: OpenMode::ReadOnly,
                ..config
            },
        )),
        (StoreAccess::ReadWrite, OpenMode::ReadOnly) => Err(NodeDbError::bad_request(
            "open_mode is ReadOnly but the storage accepts writes: open the storage with \
             PagedbStorage::open_read_only, or use NodeDbLite::open_read_only",
        )),
        (StoreAccess::ReadWrite, OpenMode::Create | OpenMode::OpenExisting) => {
            Ok((StoreAccess::ReadWrite, config))
        }
    }
}

/// The error a failed open reports. Under a read-only access, a write an
/// open step tried reads as the store needing a writable open first.
pub(super) fn open_error(error: NodeDbError, access: StoreAccess) -> NodeDbError {
    if access.persists() || error.code() != ErrorCode::MIRROR_READ_ONLY {
        return error;
    }
    NodeDbError::from(LiteError::WritableOpenRequired {
        detail: format!("an open step needs to write: {error}"),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::pagedb_storage::PagedbStorageMem;

    #[tokio::test]
    async fn a_read_only_config_over_writable_storage_is_refused() {
        let storage = PagedbStorageMem::open_in_memory().await.unwrap();
        let config = LiteConfig {
            open_mode: OpenMode::ReadOnly,
            ..LiteConfig::default()
        };
        let error = settle_access(&storage, config).err().unwrap();
        assert_eq!(error.code(), ErrorCode::BAD_REQUEST, "{error}");
        let (access, _) = settle_access(&storage, LiteConfig::default()).unwrap();
        assert_eq!(access, StoreAccess::ReadWrite);
    }

    #[test]
    fn a_read_only_write_during_open_needs_a_writable_open() {
        let refused = NodeDbError::from(LiteError::ReadOnly {
            operation: "write".into(),
        });
        let mapped = open_error(refused, StoreAccess::ReadOnly);
        assert_eq!(mapped.code(), ErrorCode::OBJECT_NOT_READY, "{mapped}");
        let kept = open_error(
            NodeDbError::from(LiteError::ReadOnly {
                operation: "write".into(),
            }),
            StoreAccess::ReadWrite,
        );
        assert_eq!(kept.code(), ErrorCode::MIRROR_READ_ONLY);
    }
}
