// SPDX-License-Identifier: BUSL-1.1

//! Local-only mode: no sync queue, no document history.
//!
//! With sync disabled no write queues a delta. Each document persists as one
//! row holding its current value. The in-memory documents are rebuilt from
//! their current values, so deleted keys and old values leave memory too.

use std::sync::Arc;

use crate::error::LiteError;

use super::cell::{CrdtCell, history_unavailable_error};
use super::local_rows::{StoredNode, build_state};
use super::types::{CrdtEngine, LOCAL_REBUILD_MIN_OPS};

impl CrdtEngine {
    /// Switch local-only mode on or off. Open sets it before it loads state.
    pub fn set_local_only(&mut self, local_only: bool) {
        if self.local_only != local_only {
            self.local_only = local_only;
            self.sync_published();
        }
    }

    /// Whether this engine runs in local-only mode.
    pub fn is_local_only(&self) -> bool {
        self.local_only
    }

    /// Refuse a version-history operation in local-only mode.
    ///
    /// Local-only mode keeps no history, so `op` has nothing to read.
    pub(crate) fn check_history_available(&self, op: &str) -> Result<(), LiteError> {
        if self.local_only {
            return Err(history_unavailable_error(op));
        }
        Ok(())
    }

    /// Mark rows `ids` of `collection` as changed since their stored form.
    pub(in crate::engine::crdt) fn mark_rows_dirty<'a>(
        &mut self,
        collection: &str,
        ids: impl IntoIterator<Item = &'a str>,
    ) {
        if !self.local_only {
            return;
        }
        let dirty = self.local_dirty.entry(collection.to_owned()).or_default();
        for id in ids {
            self.local_revision += 1;
            dirty.insert(id.to_owned(), self.local_revision);
        }
    }

    /// Drop every dirty mark of `collection`. Open calls this once a
    /// collection's stored rows match its loaded document.
    pub(crate) fn clear_dirty_rows(&mut self, collection: &str) {
        self.local_dirty.remove(collection);
    }

    /// Record that `collection`'s stored marker is durable.
    pub(crate) fn adopt_local_marker(&mut self, collection: &str) {
        self.local_marked.insert(collection.to_owned());
    }

    /// Replace `collection`'s document with one rebuilt from its current
    /// values. The rebuilt document has no history and no deleted keys.
    ///
    /// The rebuild reads the rows as they are stored, so the document in
    /// memory and the document a reopen loads are the same.
    pub(crate) fn rebuild_fresh(&mut self, collection: &str) -> Result<(), LiteError> {
        self.check_preparation_lease(collection)?;
        let Some(cell) = self.states.get(collection) else {
            return Ok(());
        };
        let rows = cell.with_state(|state| Self::stored_rows(collection, state))?;
        let rebuilt = self.fresh_state(collection, &rows)?;
        self.install_fresh(collection, rebuilt);
        Ok(())
    }

    /// A document for `collection` built from `rows` under its peer id.
    pub(in crate::engine::crdt) fn fresh_state(
        &self,
        collection: &str,
        rows: &[(String, StoredNode)],
    ) -> Result<nodedb_crdt::CrdtState, LiteError> {
        build_state(
            Self::collection_peer_id(self.peer_id, collection),
            collection,
            rows,
        )
    }

    pub(super) fn install_fresh(&mut self, collection: &str, state: nodedb_crdt::CrdtState) {
        let ops = state.local_op_counter();
        self.states
            .insert(collection.to_owned(), Arc::new(CrdtCell::new(state)));
        self.sync_states.remove(collection);
        self.clear_sync_persistence_marks(Some(collection));
        self.local_rebuilt_ops.insert(collection.to_owned(), ops);
        // A write planned against the replaced document is stale.
        self.flushed_versions.remove(collection);
        self.advance_state_epoch(collection);
        self.sync_published();
    }

    /// Rebuild `collection` once its operations since the last rebuild reach
    /// the count that rebuild left. This keeps memory near the current value.
    ///
    /// The write that grew the history has already applied. A failed rebuild
    /// keeps the current document and is logged, so the write still stands.
    pub(in crate::engine::crdt) fn bound_local_history(&mut self, collection: &str) {
        if !self.local_only || self.collection_is_prepared(collection) {
            return;
        }
        let Some(state) = self.states.get(collection) else {
            return;
        };
        let base = self.local_rebuilt_ops.get(collection).copied().unwrap_or(0);
        let grown = state.local_op_counter().saturating_sub(base);
        if grown < base.max(LOCAL_REBUILD_MIN_OPS) {
            return;
        }
        if let Err(error) = self.rebuild_fresh(collection) {
            tracing::error!(
                collection,
                %error,
                "local-only rebuild failed; the collection keeps its current document"
            );
        }
    }

    /// Install `collection`'s document built from its stored `rows`, at open.
    ///
    /// The stored rows match the document, so no row is dirty after this.
    pub(crate) fn adopt_stored_rows(
        &mut self,
        collection: &str,
        rows: &[(String, StoredNode)],
    ) -> Result<(), LiteError> {
        let state = self.fresh_state(collection, rows)?;
        self.install_fresh(collection, state);
        let reconciled = self.reconcile_live_collection(collection);
        self.clear_dirty_rows(collection);
        reconciled
    }

    /// Names of the collections that hold a document, in name order.
    pub(crate) fn state_collections(&self) -> Vec<String> {
        self.states.keys().cloned().collect()
    }

    /// Rebuild every collection from its current values.
    pub(in crate::engine::crdt) fn rebuild_all_fresh(&mut self) -> Result<(), LiteError> {
        self.check_all_preparation_leases()?;
        let collections: Vec<String> = self.states.keys().cloned().collect();
        for collection in collections {
            self.rebuild_fresh(&collection)?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::CrdtEngine;
    use crate::engine::crdt::engine::CrdtUnitWrite;
    use crate::engine::crdt::engine::test_support::{crdt_memory, publish};
    use crate::error::LiteError;
    use loro::LoroValue;

    fn local_engine() -> CrdtEngine {
        let mut engine = CrdtEngine::new(9).unwrap();
        engine.set_local_only(true);
        engine
    }

    #[test]
    fn local_only_writes_queue_no_delta() {
        let mut engine = local_engine();
        assert_eq!(
            engine
                .upsert("docs", "a", &[("v", LoroValue::I64(1))])
                .unwrap(),
            0
        );
        engine
            .set_fields("docs", "a", &[("w", LoroValue::I64(2))])
            .unwrap();
        let unit = engine
            .prepare_unit(
                "docs",
                &[("b", CrdtUnitWrite::Upsert(&[]))],
                true,
                crdt_memory(),
            )
            .unwrap();
        assert!(
            unit.pending_deltas().is_empty(),
            "local-only stages no delta"
        );
        publish(&mut engine, unit);
        engine.delete("docs", "a").unwrap();
        assert_eq!(engine.pending_count(), 0);
        assert!(!engine.has_unpersisted_deltas());
        assert!(engine.exists("docs", "b"));
    }

    #[test]
    fn history_reads_are_refused() {
        let mut engine = local_engine();
        engine
            .upsert("docs", "a", &[("v", LoroValue::I64(1))])
            .unwrap();
        let version = loro::VersionVector::default();
        for error in [
            engine.export_delta_from("docs", &version).unwrap_err(),
            engine
                .restore_to_version("docs", "a", &version)
                .unwrap_err(),
            engine.compact_at_version("docs", &version).unwrap_err(),
        ] {
            assert!(matches!(error, LiteError::Unsupported { .. }), "{error:?}");
        }
    }

    #[test]
    fn a_rebuild_keeps_current_values_and_drops_history() {
        let mut engine = local_engine();
        for n in 0..10 {
            engine
                .upsert("docs", "a", &[("v", LoroValue::I64(n))])
                .unwrap();
        }
        engine
            .upsert("docs", "gone", &[("v", LoroValue::I64(0))])
            .unwrap();
        engine.delete("docs", "gone").unwrap();
        let before = engine.state("docs").unwrap().local_op_counter();
        engine.rebuild_fresh("docs").unwrap();
        let state = engine.state("docs").unwrap();
        assert!(state.local_op_counter() < before);
        assert_eq!(state.row_ids("docs"), vec!["a".to_string()]);
        assert_eq!(engine.read_field("docs", "a", "v"), Some(LoroValue::I64(9)));
    }

    #[test]
    fn history_grows_to_a_bound_then_rebuilds() {
        let mut engine = local_engine();
        for n in 0..(i64::from(super::LOCAL_REBUILD_MIN_OPS) * 3) {
            engine
                .upsert("docs", "a", &[("v", LoroValue::I64(n))])
                .unwrap();
        }
        let ops = engine.state("docs").unwrap().local_op_counter();
        assert!(
            ops <= super::LOCAL_REBUILD_MIN_OPS + 2,
            "the document rebuilds before its history passes the bound: {ops}"
        );
    }
}
