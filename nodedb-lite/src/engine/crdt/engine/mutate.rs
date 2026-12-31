// SPDX-License-Identifier: BUSL-1.1

//! Immediate row mutations and the shared delta-capture envelope.
//!
//! Test fixtures only. A production write stages a `PreparedCrdtUnit`,
//! which replaces the live document after its durable commit.

use std::sync::atomic::Ordering;

use loro::LoroValue;
use nodedb_crdt::CrdtState;

use crate::error::LiteError;

use super::live_ids::AffectedRows;
use super::rollback::{Rollback, run_with_rollback};
use super::row_write::CrdtUnitWrite;
use super::types::{CrdtBatchOp, CrdtEngine, CrdtRowOp, CrdtRowWrite, PendingDelta};

impl CrdtEngine {
    // ─── Mutations ───────────────────────────────────────────────────

    /// Insert or update a document (used by document_put, vector_insert metadata, etc.).
    ///
    /// Generates a Loro delta and accumulates it as a pending sync item.
    pub fn upsert(
        &mut self,
        collection: &str,
        doc_id: &str,
        fields: &[(&str, LoroValue)],
    ) -> Result<u64, LiteError> {
        self.check_unique_writes(&[(CrdtRowWrite::Upsert, collection, doc_id, fields)])?;
        if self.local_only {
            self.apply_local_row_write(collection, doc_id, CrdtUnitWrite::Upsert(fields))?;
            return Ok(0);
        }
        let (_, mutation_id) =
            self.with_delta_capture(collection, doc_id, "upsert", Rollback::RowImage, |state| {
                state
                    .upsert(collection, doc_id, fields)
                    .map_err(|e| LiteError::crdt("CRDT upsert", e))
            })?;
        Ok(mutation_id)
    }

    /// Partial-merge write: set exactly the provided scalar fields on a row,
    /// leaving untouched keys intact.
    ///
    /// This is `upsert` without its full-projection prune — the UPDATE SET
    /// semantic behind `CrdtOp::DocUpsert { partial: true }`. Delta export and
    /// pending-sync accounting are identical to `upsert`.
    pub fn set_fields(
        &mut self,
        collection: &str,
        doc_id: &str,
        fields: &[(&str, LoroValue)],
    ) -> Result<u64, LiteError> {
        self.check_unique_writes(&[(CrdtRowWrite::SetFields, collection, doc_id, fields)])?;
        if self.local_only {
            self.apply_local_row_write(collection, doc_id, CrdtUnitWrite::SetFields(fields))?;
            return Ok(0);
        }
        let (_, mutation_id) = self.with_delta_capture(
            collection,
            doc_id,
            "set_fields",
            Rollback::RowImage,
            |state| {
                state
                    .set_fields(collection, doc_id, fields)
                    .map_err(|e| LiteError::crdt("CRDT set_fields", e))
            },
        )?;
        Ok(mutation_id)
    }

    /// Delete the named scalar fields from a row, leaving every other key
    /// intact. An absent row or field authors nothing.
    ///
    /// Returns `(fields removed, mutation id)`. The mutation ID is 0 when
    /// nothing was removed and no delta was enqueued.
    pub fn remove_fields(
        &mut self,
        collection: &str,
        doc_id: &str,
        fields: &[&str],
    ) -> Result<(usize, u64), LiteError> {
        if self.local_only {
            let removed = self.apply_local_row_write(
                collection,
                doc_id,
                CrdtUnitWrite::RemoveFields(fields),
            )?;
            return Ok((removed, 0));
        }
        self.with_delta_capture(
            collection,
            doc_id,
            "remove_fields",
            Rollback::RowImage,
            |state| {
                state
                    .remove_fields(collection, doc_id, fields)
                    .map_err(|e| LiteError::crdt("CRDT remove_fields", e))
            },
        )
    }

    /// Delete a document/row.
    pub fn delete(&mut self, collection: &str, doc_id: &str) -> Result<u64, LiteError> {
        if self.local_only {
            self.apply_local_row_write(collection, doc_id, CrdtUnitWrite::Delete)?;
            return Ok(0);
        }
        let (_, mutation_id) =
            self.with_delta_capture(collection, doc_id, "delete", Rollback::Keep, |state| {
                state
                    .delete(collection, doc_id)
                    .map_err(|e| LiteError::crdt("CRDT delete", e))
            })?;
        Ok(mutation_id)
    }

    fn apply_local_row_write(
        &mut self,
        collection: &str,
        doc_id: &str,
        write: CrdtUnitWrite<'_>,
    ) -> Result<usize, LiteError> {
        let removed = self.local_state_mut(collection, |local| {
            local.apply_write(collection, doc_id, write)
        })??;
        self.sync_indexes(collection, [doc_id])?;
        Ok(removed)
    }

    /// Batch upsert: apply N mutations, emitting one delta per row.
    ///
    /// Ops may span collections. Each row gets its own `PendingDelta` tagged
    /// with its real collection and document ID — a delta covering several
    /// rows (or several collections) is not independently applicable by the
    /// receiver, which commits per row and stores documents per collection.
    ///
    /// Returns the mutation ID of the last delta enqueued, or 0 if `ops` is
    /// empty.
    pub fn batch_upsert(&mut self, ops: &[CrdtBatchOp<'_>]) -> Result<u64, LiteError> {
        let rows: Vec<CrdtRowOp<'_>> = ops
            .iter()
            .map(|&(collection, doc_id, fields)| (CrdtRowWrite::Upsert, collection, doc_id, fields))
            .collect();
        self.check_unique_writes(&rows)?;
        let mut last_mutation_id = 0;
        for &(collection, doc_id, fields) in ops {
            if self.local_only {
                self.apply_local_row_write(collection, doc_id, CrdtUnitWrite::Upsert(fields))?;
                continue;
            }
            let (_, mutation_id) = self.with_delta_capture(
                collection,
                doc_id,
                "batch upsert",
                Rollback::RowImage,
                |state| {
                    state
                        .upsert(collection, doc_id, fields)
                        .map_err(|e| LiteError::crdt("CRDT batch upsert", e))
                },
            )?;
            if mutation_id != 0 {
                last_mutation_id = mutation_id;
            }
        }
        Ok(last_mutation_id)
    }

    /// Batch of mixed row writes: each op is a full-row `upsert` or a
    /// field-merging `set_fields`, applied in order under one engine borrow.
    ///
    /// Emits one delta per row, as [`Self::batch_upsert`] does. Returns the
    /// mutation ID of every delta enqueued, in op order. A row write that
    /// authored nothing enqueues no delta and contributes no ID.
    pub fn batch_write(&mut self, ops: &[CrdtRowOp<'_>]) -> Result<Vec<u64>, LiteError> {
        self.check_unique_writes(ops)?;
        let mut mutation_ids = Vec::with_capacity(ops.len());
        for &(mode, collection, doc_id, fields) in ops {
            if self.local_only {
                let write = match mode {
                    CrdtRowWrite::Upsert => CrdtUnitWrite::Upsert(fields),
                    CrdtRowWrite::SetFields => CrdtUnitWrite::SetFields(fields),
                };
                self.apply_local_row_write(collection, doc_id, write)?;
                continue;
            }
            let (_, mutation_id) = self.with_delta_capture(
                collection,
                doc_id,
                "batch write",
                Rollback::RowImage,
                |state| {
                    match mode {
                        CrdtRowWrite::Upsert => state.upsert(collection, doc_id, fields),
                        CrdtRowWrite::SetFields => state.set_fields(collection, doc_id, fields),
                    }
                    .map_err(|e| LiteError::crdt("CRDT batch write", e))
                },
            )?;
            if mutation_id != 0 {
                mutation_ids.push(mutation_id);
            }
        }
        Ok(mutation_ids)
    }

    /// Delete all documents in a collection in a single batch.
    /// Returns the number of documents deleted. Generates one delta.
    pub fn clear_collection(&mut self, collection: &str) -> Result<usize, LiteError> {
        if !self.states.contains_key(collection) {
            return Ok(0);
        }
        if self.local_only {
            let count = self.local_state_mut(collection, |local| local.clear())?;
            self.reconcile_live_collection(collection)?;
            self.clear_index_entries(collection);
            return Ok(count);
        }
        let (count, _) = self.capture_affected(
            collection,
            "*",
            AffectedRows::Collection,
            Rollback::Keep,
            "clear collection",
            |state| {
                state
                    .clear_collection(collection)
                    .map_err(|e| LiteError::crdt("clear collection", e))
            },
        )?;
        self.clear_index_entries(collection);
        Ok(count)
    }

    // ─── Shared Delta-Capture Envelope ───────────────────────────────

    /// Run `body` against the collection's document, capture the resulting
    /// Loro delta against the pre-mutation version vector, and push it onto
    /// the pending-deltas queue tagged with a fresh mutation ID.
    ///
    /// A failed `body` is undone as `rollback` says. The operations it
    /// committed, and the compensating ones, are still enqueued as one delta
    /// before its error returns: see [`super::rollback`].
    ///
    /// Returns `body`'s value alongside the assigned mutation ID; the ID is 0
    /// when the mutation produced no operations and nothing was enqueued (an
    /// empty delta blob is not importable by the receiver).
    ///
    /// In local-only mode no delta is exported or queued, and the ID is 0.
    pub(super) fn with_delta_capture<F, T>(
        &mut self,
        collection: &str,
        document_id: &str,
        op_name: &str,
        rollback: Rollback,
        body: F,
    ) -> Result<(T, u64), LiteError>
    where
        F: FnOnce(&CrdtState) -> Result<T, LiteError>,
    {
        self.capture_affected(
            collection,
            document_id,
            AffectedRows::One(document_id),
            rollback,
            op_name,
            body,
        )
    }

    /// `rollback` applies to a single affected row. A collection-wide body
    /// has no row image and keeps what it committed.
    fn capture_affected<F, T>(
        &mut self,
        collection: &str,
        document_id: &str,
        affected: AffectedRows<'_>,
        rollback: Rollback,
        op_name: &str,
        body: F,
    ) -> Result<(T, u64), LiteError>
    where
        F: FnOnce(&CrdtState) -> Result<T, LiteError>,
    {
        let image_row = match (rollback, &affected) {
            (Rollback::RowImage, AffectedRows::One(row)) => Some(*row),
            _ => None,
        };
        let result: Result<(Result<T, LiteError>, Vec<u8>), LiteError> = if self.local_only {
            self.state_mut(collection, |state| {
                let outcome = run_with_rollback(state, collection, image_row, body);
                Ok((outcome, Vec::new()))
            })?
        } else {
            let inner = self.sync_state_mut(collection, |sync_state| {
                let version_before = sync_state.oplog_version_vector();
                let counter_before = sync_state.local_op_counter();
                let outcome = run_with_rollback(sync_state, collection, image_row, body);
                if sync_state.local_op_counter() == counter_before {
                    return Ok((outcome, Vec::new()));
                }
                let delta_bytes = sync_state
                    .export_updates_since(&version_before)
                    .map_err(|e| LiteError::crdt(&format!("{op_name} delta export"), e))?;
                Ok((outcome, delta_bytes))
            })?;
            match inner {
                Ok((outcome, delta_bytes)) => {
                    if !delta_bytes.is_empty() {
                        self.state_mut(collection, |state| state.import_local(&delta_bytes))?
                            .map_err(|e| LiteError::crdt(&format!("{op_name} view import"), e))?;
                    }
                    Ok((outcome, delta_bytes))
                }
                Err(err) => Err(err),
            }
        };
        // The authored delta is queued even when the index upkeep fails, so
        // the queue always matches the document. The upkeep error returns
        // after it.
        let reconciled = self.reconcile_affected(collection, affected);
        let (outcome, delta_bytes) = result?;

        let mutation_id = if delta_bytes.is_empty() {
            0
        } else {
            self.enqueue_delta(collection, document_id, delta_bytes)
        };
        self.bound_local_history(collection);
        reconciled?;
        Ok((outcome?, mutation_id))
    }

    /// Push `delta_bytes` onto the pending-deltas queue under a fresh
    /// mutation ID, and return the ID. Local-only mode queues nothing and
    /// returns 0.
    fn enqueue_delta(&mut self, collection: &str, document_id: &str, delta_bytes: Vec<u8>) -> u64 {
        if self.local_only {
            return 0;
        }
        let mutation_id = self.next_mutation_id.fetch_add(1, Ordering::Relaxed);
        self.pending_delta_bytes = self.pending_delta_bytes.saturating_add(delta_bytes.len());
        self.pending_deltas.push(PendingDelta {
            mutation_id,
            collection: collection.to_string(),
            document_id: document_id.to_string(),
            delta_bytes,
            seq: 0,
            valid_from_ms: None,
            valid_until_ms: None,
            interval_only: false,
            history_ordinal: None,
            local_intent: None,
        });
        self.mark_delta_unpersisted(mutation_id);
        mutation_id
    }
}

#[cfg(test)]
#[path = "mutate_tests.rs"]
mod tests;
