// SPDX-License-Identifier: Apache-2.0

//! Shared source-history fault storage for unit tests.

use crate::PagedbStorageMem;
use crate::error::LiteError;
use crate::storage::engine::{KvPair, PrefixScan, StorageEngine, WriteOp};

#[path = "../../tests/support/history_fault_storage.rs"]
mod history_fault_storage;

pub(crate) use history_fault_storage::{HistoryFaultControl, HistoryFaultStorage};
