// SPDX-License-Identifier: BUSL-1.1

//! Stage a Loro update in a private collection fork.

use nodedb_crdt::{CrdtState, TrackedImport};
use nodedb_mem::ScopedMemory;

use crate::auth::RlsOp;
use crate::error::LiteError;

use super::lifecycle::warn_if_fully_trimmed;
use super::local_rows::{RowShape, build_state, flat_row, nested_row, structural_copy};
use super::prepared::{PreparedBacking, PreparedCrdtUnit};
use super::types::CrdtEngine;

impl CrdtEngine {
    /// Fork `collection` and import the remote update `data` into the fork.
    ///
    /// The live document stays unchanged until the unit publishes after its
    /// durable commit. A failed import drops the fork, so it leaves no trace.
    /// The unit queues nothing for Origin. Its touched rows are the rows an
    /// applied operation of the update wrote, so a re-delivered update
    /// touches none.
    pub fn prepare_remote_import(
        &mut self,
        collection: &str,
        data: &[u8],
        memory: ScopedMemory,
    ) -> Result<PreparedCrdtUnit, LiteError> {
        self.prepare_import(collection, data, memory, ImportKind::Remote)
    }

    /// Fork `collection` and import update `data`, which this device wrote
    /// itself, into the fork. A re-issued RESTORE snapshot comes here.
    ///
    /// Admitted as local, like [`Self::import_local_tracked`]. The live
    /// document stays unchanged until the unit publishes after its durable
    /// commit. A failed import drops the fork, so it leaves no trace. The
    /// update is this device's own state, so the unit queues nothing for
    /// Origin, with sync on or off. In local-only mode the commit stores
    /// each touched row. The touched rows are the rows an applied operation
    /// of the update wrote.
    pub fn prepare_local_import(
        &mut self,
        collection: &str,
        data: &[u8],
        memory: ScopedMemory,
    ) -> Result<PreparedCrdtUnit, LiteError> {
        self.prepare_import(collection, data, memory, ImportKind::Local)
    }

    fn prepare_import(
        &mut self,
        collection: &str,
        data: &[u8],
        memory: ScopedMemory,
        kind: ImportKind,
    ) -> Result<PreparedCrdtUnit, LiteError> {
        let rls_auth = if matches!(kind, ImportKind::Remote)
            && self.rls_policies.has_write_policy(collection)
        {
            let Some(auth) = self.auth_context.get() else {
                return Err(LiteError::AuthorizationDenied {
                    resource: format!(
                        "RLS policy on '{collection}' requires an authenticated context for remote CRDT import"
                    ),
                });
            };
            Some(auth)
        } else {
            None
        };
        let mut unit = self.prepare_unit(collection, &[], false, memory)?;
        let sync_bytes = if matches!(kind, ImportKind::Remote) && !self.local_only {
            self.sync_states
                .get(collection)
                .map_or(0, |cell| cell.estimated_memory_bytes())
        } else {
            0
        };
        unit.reserve(
            data.len()
                .saturating_mul(2)
                .saturating_add(sync_bytes)
                .saturating_add(512),
        )?;
        unit.valid = false;
        let peer_id = Self::collection_peer_id(self.peer_id, collection);
        let changed_local = match &mut unit.backing {
            PreparedBacking::Crdt {
                state, sync_state, ..
            } => {
                if matches!(kind, ImportKind::Remote) && !self.local_only {
                    let next_sync = match self.sync_states.get(collection) {
                        Some(cell) => cell
                            .fork_for_write()
                            .map_err(|error| LiteError::crdt("native sync remote fork", error))?,
                        None => CrdtState::new(peer_id)
                            .map_err(|error| LiteError::crdt("native sync remote fork", error))?,
                    };
                    let sync_tracked = kind.import(&next_sync, collection, data);
                    let _ = sync_tracked.outcome.map_err(|error| {
                        LiteError::crdt(
                            &format!("{} import for '{collection}'", kind.name()),
                            error,
                        )
                    })?;
                    *sync_state = Some(next_sync);
                }
                let tracked = kind.import(state, collection, data);
                let admission = tracked.outcome.map_err(|error| {
                    LiteError::crdt(&format!("{} import for '{collection}'", kind.name()), error)
                })?;
                warn_if_fully_trimmed(collection, kind.name(), &admission);
                Some((tracked.changed_rows, None))
            }
            PreparedBacking::Local(local) => {
                let temp = build_state(peer_id, collection, &local.base.stored_rows())?;
                let tracked = kind.import(&temp, collection, data);
                let admission = tracked.outcome.map_err(|error| {
                    LiteError::crdt(&format!("{} import for '{collection}'", kind.name()), error)
                })?;
                warn_if_fully_trimmed(collection, kind.name(), &admission);
                let mut copy = None;
                let mut staged_rows = Vec::with_capacity(tracked.changed_rows.len());
                for id in tracked.changed_rows {
                    let node = match flat_row(&temp, collection, &id)? {
                        RowShape::Absent => None,
                        RowShape::Flat(node) => Some(node),
                        RowShape::Nested => {
                            let doc = match copy.take() {
                                Some(doc) => doc,
                                None => structural_copy(collection, &temp)?,
                            };
                            let node = nested_row(&doc, collection, &id)?;
                            copy = Some(doc);
                            node
                        }
                    };
                    let deep = local.stage_node(id.clone(), node)?;
                    staged_rows.push((id, deep));
                }
                Some((Default::default(), Some(staged_rows)))
            }
        };
        if let Some((changed_rows, staged_rows)) = changed_local {
            for id in changed_rows {
                unit.track_row(id)?;
            }
            if let Some(staged_rows) = staged_rows {
                for (id, deep) in staged_rows {
                    unit.record_touched_row(id, deep)?;
                }
            }
        }
        if let Some(auth) = rls_auth {
            for (id, body) in &unit.rows {
                let prior = match &unit.backing {
                    PreparedBacking::Crdt { .. } => self
                        .states
                        .get(collection)
                        .and_then(|cell| cell.read_row_deep(collection, id)),
                    PreparedBacking::Local(local) => local.base.read_row_deep(id),
                };
                match (body.as_ref(), prior.as_ref()) {
                    (Some(after), Some(before)) => {
                        let prior_row = crate::query::document_ops::policy::native_public_row(
                            id, before, "id",
                        )?;
                        self.rls_policies.admit_write(
                            collection,
                            RlsOp::Update,
                            Some(&auth),
                            &prior_row,
                        )?;
                        let after_row =
                            crate::query::document_ops::policy::native_public_row(id, after, "id")?;
                        self.rls_policies.admit_write(
                            collection,
                            RlsOp::Update,
                            Some(&auth),
                            &after_row,
                        )?;
                    }
                    (Some(after), None) => {
                        let row =
                            crate::query::document_ops::policy::native_public_row(id, after, "id")?;
                        self.rls_policies.admit_write(
                            collection,
                            RlsOp::Insert,
                            Some(&auth),
                            &row,
                        )?;
                    }
                    (None, Some(before)) => {
                        let row = crate::query::document_ops::policy::native_public_row(
                            id, before, "id",
                        )?;
                        self.rls_policies.admit_write(
                            collection,
                            RlsOp::Delete,
                            Some(&auth),
                            &row,
                        )?;
                    }
                    (None, None) => continue,
                }
            }
        }
        unit.valid = true;
        Ok(unit)
    }
}

/// Who wrote an imported update, which sets its admission.
#[derive(Clone, Copy)]
enum ImportKind {
    /// A peer or Origin. The size ceilings of an untrusted update apply.
    Remote,
    /// This device.
    Local,
}

impl ImportKind {
    fn import(self, state: &CrdtState, collection: &str, data: &[u8]) -> TrackedImport {
        match self {
            Self::Remote => state.import_tracked(collection, data),
            Self::Local => state.import_local_tracked(collection, data),
        }
    }

    fn name(self) -> &'static str {
        match self {
            Self::Remote => "remote delta",
            Self::Local => "update",
        }
    }
}
