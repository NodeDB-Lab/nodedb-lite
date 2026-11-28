// SPDX-License-Identifier: Apache-2.0

//! Shared source-history fault storage for unit tests.

use crate::PagedbStorageMem;
use crate::error::LiteError;
use crate::storage::engine::{KvPair, PrefixScan, StorageEngine, WriteOp};

#[path = "../../tests/support/history_fault_storage.rs"]
mod history_fault_storage;

pub(crate) use history_fault_storage::{HistoryFaultControl, HistoryFaultStorage};

/// A database over in-memory fault storage with no background flush, and
/// the control that arms its faults.
pub(crate) async fn open_fault_db() -> (
    std::sync::Arc<crate::NodeDbLite<HistoryFaultStorage>>,
    std::sync::Arc<HistoryFaultControl>,
) {
    let mode = std::sync::Arc::new(HistoryFaultControl::default());
    let storage = HistoryFaultStorage {
        inner: PagedbStorageMem::open_in_memory().await.expect("storage"),
        mode: std::sync::Arc::clone(&mode),
    };
    let db = crate::NodeDbLite::open_with_config(
        storage,
        crate::LiteConfig {
            auto_flush_ms: 0,
            ..crate::LiteConfig::default()
        },
    )
    .await
    .expect("open");
    (db, mode)
}
