// SPDX-License-Identifier: BUSL-1.1

//! What a flush or a source commit stores for a local-only collection.
//!
//! A write stores only the rows it changed: a live row stores its current
//! value, a deleted row removes its key. No Loro snapshot or update is
//! written, so storage holds no old value and no deleted id.

use std::collections::BTreeMap;

use nodedb_crdt::CrdtState;

use crate::error::LiteError;

use super::checkpoint::{CrdtWrite, LocalRowWrite};
use super::local_rows::{
    RowShape, encode_node, flat_row, local_row_key, nested_row, structural_copy,
};
use super::types::CrdtEngine;

impl CrdtEngine {
    /// Plan the rows of `collection` that changed since their stored form.
    ///
    /// `touched` names rows a candidate changed beyond the engine's dirty
    /// marks. Values come from `state`. Returns `None` when nothing changed
    /// and the collection marker is already stored.
    pub(super) fn plan_collection_rows<'a>(
        &self,
        collection: &str,
        state: &CrdtState,
        touched: impl IntoIterator<Item = &'a str>,
    ) -> Result<Option<CrdtWrite>, LiteError> {
        let mut ids: BTreeMap<&str, Option<u64>> = BTreeMap::new();
        if let Some(dirty) = self.local_dirty.get(collection) {
            for (id, revision) in dirty {
                ids.insert(id.as_str(), Some(*revision));
            }
        }
        for id in touched {
            ids.entry(id).or_insert(None);
        }
        let marker = !self.local_marked.contains(collection);
        if ids.is_empty() && !marker {
            return Ok(None);
        }
        let mut copy = None;
        let mut rows = Vec::with_capacity(ids.len());
        let mut row_revisions = Vec::with_capacity(ids.len());
        for (id, revision) in ids {
            let node = match flat_row(state, collection, id)? {
                RowShape::Absent => None,
                RowShape::Flat(node) => Some(node),
                RowShape::Nested => {
                    let doc = match copy.take() {
                        Some(doc) => doc,
                        None => structural_copy(collection, state)?,
                    };
                    let node = nested_row(&doc, collection, id)?;
                    copy = Some(doc);
                    node
                }
            };
            rows.push(LocalRowWrite {
                key: local_row_key(collection, id)?,
                body: node.as_ref().map(encode_node).transpose()?,
            });
            if let Some(revision) = revision {
                row_revisions.push((id.to_owned(), revision));
            }
        }
        Ok(Some(CrdtWrite::local_rows(
            collection,
            marker,
            rows,
            row_revisions,
            self.state_epoch(collection),
            self.persistence_revisions
                .get(collection)
                .copied()
                .unwrap_or(0),
        )))
    }

    /// Whether `collection` has anything a write must store.
    pub(super) fn collection_needs_write(
        &self,
        collection: &str,
        state: &CrdtState,
        sync_state: Option<&CrdtState>,
    ) -> bool {
        if self.local_only {
            return !self.local_marked.contains(collection)
                || self
                    .local_dirty
                    .get(collection)
                    .is_some_and(|dirty| !dirty.is_empty());
        }
        if self.flushed_versions.get(collection) != Some(&state.oplog_version_vector()) {
            return true;
        }
        if let Some(sync) = sync_state {
            return self.sync_flushed_versions.get(collection)
                != Some(&sync.oplog_version_vector());
        }
        false
    }

    /// Clear the dirty marks a committed rows write stored. A mark whose
    /// revision has moved on was set after the plan, so it stays.
    pub(super) fn clear_persisted_rows(&mut self, collection: &str, stored: &[(String, u64)]) {
        let Some(dirty) = self.local_dirty.get_mut(collection) else {
            return;
        };
        for (id, revision) in stored {
            if dirty.get(id) == Some(revision) {
                dirty.remove(id);
            }
        }
        if dirty.is_empty() {
            self.local_dirty.remove(collection);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::super::checkpoint::CrdtWriteKind;
    use super::CrdtEngine;
    use loro::LoroValue;

    #[test]
    fn a_flush_stores_only_changed_rows() {
        let mut engine = CrdtEngine::new(3).unwrap();
        engine.set_local_only(true);
        engine
            .upsert("docs", "a", &[("v", LoroValue::I64(1))])
            .unwrap();
        engine
            .upsert("docs", "b", &[("v", LoroValue::I64(2))])
            .unwrap();
        let plan = engine.plan_persistence().unwrap();
        assert_eq!(plan.len(), 1);
        assert!(matches!(plan[0].kind, CrdtWriteKind::Rows { marker: true }));
        assert_eq!(plan[0].rows.len(), 2);
        assert!(plan[0].bytes.is_empty());
        engine.mark_persisted(plan.iter().map(|write| write.persisted()));
        assert!(engine.plan_persistence().unwrap().is_empty());

        engine.delete("docs", "a").unwrap();
        let plan = engine.plan_persistence().unwrap();
        assert_eq!(plan.len(), 1);
        assert!(matches!(
            plan[0].kind,
            CrdtWriteKind::Rows { marker: false }
        ));
        assert_eq!(plan[0].rows.len(), 1);
        assert!(plan[0].rows[0].body.is_none());
    }

    #[test]
    fn a_write_after_the_plan_stays_dirty() {
        let mut engine = CrdtEngine::new(3).unwrap();
        engine.set_local_only(true);
        engine
            .upsert("docs", "a", &[("v", LoroValue::I64(1))])
            .unwrap();
        let plan = engine.plan_persistence().unwrap();
        engine
            .upsert("docs", "a", &[("v", LoroValue::I64(2))])
            .unwrap();
        engine.mark_persisted(plan.iter().map(|write| write.persisted()));
        let replan = engine.plan_persistence().unwrap();
        assert_eq!(replan.len(), 1);
        assert_eq!(replan[0].rows.len(), 1);
    }
}
