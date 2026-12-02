// SPDX-License-Identifier: Apache-2.0
//! Begin a native write: the admission checks, the guards and the ordinal.
//!
//! Every write takes its guards in one order: the bitemporal build guard,
//! then `durable_ddl`. A write that also changes the index catalog holds
//! `durable_ddl` for writing.

use tokio::sync::{OwnedRwLockReadGuard, OwnedRwLockWriteGuard};

use crate::engine::fts::coordinator::TextMutationPermit;
use crate::error::LiteError;
use crate::query::engine::LiteQueryEngine;
use crate::runtime::next_system_ordinal;
use crate::storage::engine::StorageEngine;

use super::{HistoryWrite, crdt_memory, keeps_history};

impl HistoryWrite {
    /// [`Self::begin`] for a write that also changes the index catalog of
    /// `collection`, such as a collection drop.
    ///
    /// Returns the write and the write guard of `durable_ddl`. The caller
    /// commits the guard with the write's batch, so no strict or key-value
    /// row write and no index DDL runs until that batch publishes.
    pub(crate) async fn begin_exclusive<S: StorageEngine>(
        engine: &LiteQueryEngine<S>,
        permit: &TextMutationPermit,
        collection: &str,
    ) -> Result<(Self, OwnedRwLockWriteGuard<()>), LiteError> {
        let collections = [collection];
        let (history, build) = Self::admit(engine, permit, &collections).await?;
        let ddl = engine.indexes.admit_ddl(&engine.fts_state.commits).await?;
        let write = Self::assemble(engine, permit, &collections, history, build, None);
        Ok((write, ddl))
    }

    /// Refuse a write under the admission of an open transaction block, and
    /// a write to an unavailable database. Returns the collections of
    /// `collections` that keep history, with the bitemporal build guard when
    /// any does.
    pub(super) async fn admit<S: StorageEngine>(
        engine: &LiteQueryEngine<S>,
        permit: &TextMutationPermit,
        collections: &[&str],
    ) -> Result<(Vec<String>, Option<OwnedRwLockReadGuard<()>>), LiteError> {
        if engine.txn_blocks.block_for(permit).is_some() {
            return Err(crate::error::TxnError::NotInTransactionBlock {
                statement: format!(
                    "a write to '{}' that does not stage",
                    collections.join("', '")
                ),
            }
            .into());
        }
        engine.fts_state.commits.check_available()?;
        let mut history = Vec::new();
        for &collection in collections {
            if keeps_history(&*engine.storage, &engine.strict, collection).await? {
                history.push(collection.to_owned());
            }
        }
        let build = if history.is_empty() {
            None
        } else {
            Some(engine.indexes.bitemporal_build.clone().read_owned().await)
        };
        Ok((history, build))
    }

    /// The write over `collections` that holds `build` and `ddl`. It draws
    /// its ordinal under `permit`, after its guards.
    pub(super) fn assemble<S: StorageEngine>(
        engine: &LiteQueryEngine<S>,
        permit: &TextMutationPermit,
        collections: &[&str],
        history: Vec<String>,
        build: Option<OwnedRwLockReadGuard<()>>,
        ddl: Option<OwnedRwLockReadGuard<()>>,
    ) -> Self {
        Self {
            build,
            ddl,
            ordinal: next_system_ordinal(permit.ordinal_admission()),
            history,
            joined: collections.iter().map(|&name| name.to_owned()).collect(),
            attached: Vec::new(),
            written: Vec::new(),
            units: Vec::new(),
            memory: crdt_memory(engine),
            permit: permit.clone(),
            authoritative: false,
        }
    }
}
