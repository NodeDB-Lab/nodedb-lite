// SPDX-License-Identifier: BUSL-1.1

//! Install a private candidate at open, before any reader exists.

use std::sync::Arc;

use crate::error::LiteError;

use super::cell::CrdtCell;
use super::prepared::{PreparedBacking, PreparedCrdtUnit};
use super::types::CrdtEngine;

impl CrdtEngine {
    /// Install `unit` as the live document of its collection at open.
    ///
    /// Only an open-time step calls this: no reader exists yet, so no
    /// reader sees the change before it is durable. Nothing is stored here.
    /// The next flush stores the document and its queued deltas, as it does
    /// for an update replayed at open. A read-only open never flushes, so
    /// the change stays in memory.
    ///
    /// The touched rows' live ids and document index entries follow the
    /// installed rows.
    pub(crate) fn install_at_open(&mut self, unit: PreparedCrdtUnit) -> Result<(), LiteError> {
        self.check_unit_owner(&unit)?;
        unit.check_valid()?;
        let PreparedCrdtUnit {
            collection,
            backing,
            rows,
            pending,
            sync,
            lease,
            ..
        } = unit;
        match backing {
            PreparedBacking::Local(local) => {
                let next_local = local.materialize();
                self.states.insert(
                    collection.clone(),
                    Arc::new(CrdtCell::new_local(next_local)),
                );
            }
            PreparedBacking::Crdt {
                state,
                sync_state,
                fresh_ops,
            } => {
                self.states
                    .insert(collection.clone(), Arc::new(CrdtCell::new(state)));
                if let Some(sync_state) = sync_state {
                    self.sync_states
                        .insert(collection.clone(), Arc::new(CrdtCell::new(sync_state)));
                }
                if let Some(ops) = fresh_ops {
                    self.local_rebuilt_ops.insert(collection.clone(), ops);
                }
            }
        }
        self.sync_published();
        if sync {
            for delta in pending {
                let mutation_id = delta.mutation_id;
                self.pending_delta_bytes = self
                    .pending_delta_bytes
                    .saturating_add(delta.delta_bytes.len());
                self.pending_deltas.push(delta);
                self.mark_delta_unpersisted(mutation_id);
            }
        }
        // Dropping the lease ends the preparation, so the history bound applies.
        drop(lease);
        let synced = self.sync_indexes(&collection, rows.keys().map(String::as_str));
        self.bound_local_history(&collection);
        synced
    }
}
