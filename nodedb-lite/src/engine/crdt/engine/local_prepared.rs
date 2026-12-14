// SPDX-License-Identifier: BUSL-1.1

//! O(K) CoW write overlay and persistence planning for local-only mode.

use std::collections::BTreeMap;
use std::sync::Arc;

use loro::LoroValue;

use crate::error::LiteError;

use super::checkpoint::{CrdtWrite, LocalRowWrite};
use super::local_rows::{StoredNode, encode_node, local_row_key};
use super::local_store::{LocalCollectionState, compute_list_edit, compute_row_write};
use super::prepared_native::CrdtListEdit;
use super::row_write::CrdtUnitWrite;
use super::types::CrdtEngine;

/// O(K) CoW overlay over an immutable `Arc<LocalCollectionState>`.
pub(crate) struct PreparedLocalState {
    pub(super) base: Arc<LocalCollectionState>,
    pub(super) staged: BTreeMap<String, Option<Arc<StoredNode>>>,
    pub(super) cleared: bool,
}

impl PreparedLocalState {
    pub(crate) fn new(base: Arc<LocalCollectionState>) -> Self {
        Self {
            base,
            staged: BTreeMap::new(),
            cleared: false,
        }
    }

    /// O(1) base clone + O(K) overlay clone for savepoints.
    pub(crate) fn fork(&self) -> Self {
        Self {
            base: Arc::clone(&self.base),
            staged: self.staged.clone(),
            cleared: self.cleared,
        }
    }

    pub(crate) fn current_row(&self, id: &str) -> Option<&StoredNode> {
        if let Some(entry) = self.staged.get(id) {
            return entry.as_deref();
        }
        if self.cleared {
            return None;
        }
        self.base.get(id).map(Arc::as_ref)
    }

    pub(crate) fn apply_write(
        &mut self,
        collection: &str,
        doc_id: &str,
        write: CrdtUnitWrite<'_>,
    ) -> Result<Option<LoroValue>, LiteError> {
        let current = self.current_row(doc_id);
        let outcome = compute_row_write(collection, doc_id, current, write)?;
        let deep = match outcome.next {
            Some(node) => {
                let deep = node.to_loro_deep()?;
                if !matches!(write, CrdtUnitWrite::RemoveFields(_)) || outcome.removed > 0 {
                    self.staged.insert(doc_id.to_owned(), Some(Arc::new(node)));
                }
                Some(deep)
            }
            None => {
                self.staged.insert(doc_id.to_owned(), None);
                None
            }
        };
        Ok(deep)
    }

    pub(crate) fn apply_list_edit(
        &mut self,
        collection: &str,
        doc_id: &str,
        edit: CrdtListEdit<'_>,
    ) -> Result<Option<LoroValue>, LiteError> {
        let current = self.current_row(doc_id);
        let next = compute_list_edit(collection, doc_id, current, edit)?;
        match next {
            Some(node) => {
                let deep = node.to_loro_deep()?;
                self.staged.insert(doc_id.to_owned(), Some(Arc::new(node)));
                Ok(Some(deep))
            }
            None => current.map(StoredNode::to_loro_deep).transpose(),
        }
    }

    pub(crate) fn stage_node(
        &mut self,
        id: String,
        node: Option<StoredNode>,
    ) -> Result<Option<LoroValue>, LiteError> {
        let deep = node.as_ref().map(StoredNode::to_loro_deep).transpose()?;
        self.staged.insert(id, node.map(Arc::new));
        Ok(deep)
    }

    pub(crate) fn staged_overhead_bytes(&self) -> usize {
        self.staged.iter().fold(0usize, |acc, (id, node)| {
            acc.saturating_add(id.len())
                .saturating_add(node.as_ref().map_or(0, |n| n.estimated_bytes()))
                .saturating_add(128)
        })
    }

    /// Apply the O(K) overlay onto `base` in O(K log N).
    pub(crate) fn materialize(self) -> Arc<LocalCollectionState> {
        if self.staged.is_empty() && !self.cleared {
            return self.base;
        }
        let mut next = if self.cleared {
            LocalCollectionState::default()
        } else {
            (*self.base).clone()
        };
        for (id, node) in self.staged {
            match node {
                Some(node) => next.insert_row(id, node),
                None => {
                    next.remove_row(&id);
                }
            }
        }
        Arc::new(next)
    }
}

impl CrdtEngine {
    /// Plan changed rows for a local-only prepared candidate in O(K log K).
    pub(super) fn plan_local_prepared_rows(
        &self,
        collection: &str,
        local: &PreparedLocalState,
    ) -> Result<Option<CrdtWrite>, LiteError> {
        let mut ids: BTreeMap<&str, (Option<u64>, Option<&StoredNode>)> = BTreeMap::new();
        if let Some(dirty) = self.local_dirty.get(collection) {
            for (id, revision) in dirty {
                ids.insert(id.as_str(), (Some(*revision), local.current_row(id)));
            }
        }
        for (id, opt_node) in &local.staged {
            ids.entry(id.as_str())
                .and_modify(|(_, node)| *node = opt_node.as_deref())
                .or_insert((None, opt_node.as_deref()));
        }
        let marker = !self.local_marked.contains(collection);
        if ids.is_empty() && !marker {
            return Ok(None);
        }
        let mut rows = Vec::with_capacity(ids.len());
        let mut row_revisions = Vec::with_capacity(ids.len());
        for (id, (revision, node)) in ids {
            rows.push(LocalRowWrite {
                key: local_row_key(collection, id)?,
                body: node.map(encode_node).transpose()?,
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

    /// Plan dirty rows from a committed `LocalCollectionState` in O(K log N).
    pub(super) fn plan_local_rows_from_state(
        &self,
        collection: &str,
        local: &LocalCollectionState,
    ) -> Result<Option<CrdtWrite>, LiteError> {
        let marker = !self.local_marked.contains(collection);
        let dirty = self.local_dirty.get(collection);
        let dirty_len = dirty.map_or(0, BTreeMap::len);
        if dirty_len == 0 && !marker {
            return Ok(None);
        }
        let mut rows = Vec::with_capacity(dirty_len);
        let mut row_revisions = Vec::with_capacity(dirty_len);
        if let Some(dirty) = dirty {
            for (id, revision) in dirty {
                let node = local.get(id).map(Arc::as_ref);
                rows.push(LocalRowWrite {
                    key: local_row_key(collection, id)?,
                    body: node.map(encode_node).transpose()?,
                });
                row_revisions.push((id.clone(), *revision));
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
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use loro::LoroValue;
    use nodedb_mem::{EngineId, EngineLimits, GovernorConfig, MemoryGovernor, ScopedMemory};
    use nodedb_types::{DatabaseId, TenantId};

    use super::super::CrdtEngine;
    use super::super::prepared_native::CrdtListEdit;
    use super::super::row_write::CrdtUnitWrite;
    use crate::engine::crdt::CrdtWriteKind;

    fn memory() -> ScopedMemory {
        ScopedMemory::new(
            Arc::new(
                MemoryGovernor::new(GovernorConfig {
                    global_ceiling: 16 * 1024 * 1024,
                    engine_limits: EngineLimits::zeroed().with(EngineId::Crdt, 16 * 1024 * 1024),
                })
                .unwrap(),
            ),
            DatabaseId::new(0),
            TenantId::new(0),
            EngineId::Crdt,
        )
    }

    #[test]
    fn savepoint_fork_rolls_back_staged_changes_without_mutating_base() {
        let mut engine = CrdtEngine::new(1).unwrap();
        engine.set_local_only(true);
        engine
            .upsert("docs", "a", &[("v", LoroValue::I64(1))])
            .unwrap();

        let mut unit = engine
            .prepare_unit(
                "docs",
                &[("a", CrdtUnitWrite::SetFields(&[("v", LoroValue::I64(2))]))],
                false,
                memory(),
            )
            .unwrap();
        let saved = unit.fork().unwrap();

        engine
            .extend_prepared_unit(
                &mut unit,
                &[
                    ("a", CrdtUnitWrite::Delete),
                    ("b", CrdtUnitWrite::Upsert(&[("v", LoroValue::I64(9))])),
                ],
            )
            .unwrap();
        assert!(unit.read_deep("a").is_none());
        assert!(unit.read_deep("b").is_some());
        drop(unit);

        let restored = saved;
        assert_eq!(
            restored.read_deep("a"),
            Some(&LoroValue::Map(
                vec![("v".to_owned(), LoroValue::I64(2))].into()
            ))
        );
        assert!(restored.read_deep("b").is_none());

        let commit = engine.plan_prepared_persistence(restored).unwrap();
        let write = commit.state_write().expect("rows write");
        assert!(matches!(write.kind, CrdtWriteKind::Rows { .. }));
        drop(engine.publish_unit(commit));

        assert_eq!(engine.read_field("docs", "a", "v"), Some(LoroValue::I64(2)));
        assert!(!engine.exists("docs", "b"));
    }

    #[test]
    fn prepared_list_edits_work_in_local_only_mode() {
        let mut engine = CrdtEngine::new(1).unwrap();
        engine.set_local_only(true);
        engine
            .upsert(
                "pages",
                "p1",
                &[("title", LoroValue::String("draft".into()))],
            )
            .unwrap();

        let mut unit = engine.prepare_unit("pages", &[], false, memory()).unwrap();
        let b0 = [("id".to_owned(), LoroValue::String("b0".into()))];
        let b1 = [("id".to_owned(), LoroValue::String("b1".into()))];
        engine
            .stage_list_edit(
                &mut unit,
                "p1",
                CrdtListEdit::Insert {
                    list_path: "blocks",
                    index: 0,
                    fields: &b0,
                },
            )
            .unwrap();
        engine
            .stage_list_edit(
                &mut unit,
                "p1",
                CrdtListEdit::Insert {
                    list_path: "blocks",
                    index: 1,
                    fields: &b1,
                },
            )
            .unwrap();
        engine
            .stage_list_edit(
                &mut unit,
                "p1",
                CrdtListEdit::Move {
                    list_path: "blocks",
                    from_index: 0,
                    to_index: 1,
                },
            )
            .unwrap();
        engine
            .stage_list_edit(
                &mut unit,
                "p1",
                CrdtListEdit::Delete {
                    list_path: "blocks",
                    index: 0,
                },
            )
            .unwrap();

        let commit = engine.plan_prepared_persistence(unit).unwrap();
        drop(engine.publish_unit(commit));

        let deep = engine.read_document("pages", "p1").unwrap();
        let LoroValue::Map(map) = deep else {
            panic!("expected row map");
        };
        let Some(LoroValue::List(blocks)) = map.get("blocks") else {
            panic!("expected blocks list");
        };
        assert_eq!(blocks.len(), 1);
        let LoroValue::Map(block) = &blocks[0] else {
            panic!("expected block map");
        };
        assert_eq!(block.get("id"), Some(&LoroValue::String("b0".into())));
    }

    #[test]
    fn list_edit_on_row_deleted_in_overlay_fails_without_falling_through() {
        let mut engine = CrdtEngine::new(1).unwrap();
        engine.set_local_only(true);
        engine
            .upsert(
                "pages",
                "p1",
                &[("title", LoroValue::String("base".into()))],
            )
            .unwrap();
        let mut unit = engine
            .prepare_unit("pages", &[("p1", CrdtUnitWrite::Delete)], false, memory())
            .unwrap();
        assert!(unit.read_deep("p1").is_none());
        let b0 = [("id".to_owned(), LoroValue::String("b0".into()))];
        let err = engine
            .stage_list_edit(
                &mut unit,
                "p1",
                CrdtListEdit::Insert {
                    list_path: "blocks",
                    index: 0,
                    fields: &b0,
                },
            )
            .unwrap_err();
        assert!(matches!(
            err,
            crate::error::LiteError::UndefinedObject { .. }
        ));
        assert!(engine.plan_prepared_persistence(unit).is_err());
    }
}
