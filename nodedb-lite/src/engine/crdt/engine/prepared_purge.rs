// SPDX-License-Identifier: BUSL-1.1

//! Stage the removal of one document and every trace of it.

use nodedb_mem::ScopedMemory;

use crate::error::LiteError;

use super::prepared::{PreparedBacking, PreparedCrdtUnit};
use super::purge_clear::purge_update;
use super::row_write::CrdtUnitWrite;
use super::types::CrdtEngine;

impl CrdtEngine {
    /// Stage the purge of document `doc_id` of `collection` in a private
    /// candidate.
    ///
    /// The caller stages the candidate like any other. It prepares derived
    /// publication from the candidate's changed ids, freezes it with
    /// [`Self::plan_prepared_persistence`], and adds the commit to the source
    /// commit's units. The live document and the queue change only when the
    /// candidate publishes after its batch commits. A collection holds one
    /// candidate at a time, so the purge cannot share a source commit with
    /// another candidate of the same collection.
    ///
    /// Local-only mode: the batch removes the document's row. The candidate
    /// document is rebuilt from current values, so memory keeps no trace of
    /// the document either.
    ///
    /// Sync mode: every value of the document is cleared at every depth,
    /// then the document is deleted. Both are operations that sync to Origin.
    /// The document stays a full-history Loro document, so a later Origin
    /// delta rooted before the purge still imports. The old values stay in
    /// the local Loro history until a later history compaction at a frontier
    /// Origin has acknowledged removes them: `TemporalPurgeCrdt` and
    /// `compact_history` perform it. After that compaction the cleared
    /// containers hold no values, so no old value of the document is stored.
    /// The deleted document id stays, because a Loro merge needs the
    /// deletion to resolve later operations on the same key.
    ///
    /// Sync mode keeps every queued delta of the document. Each Loro
    /// operation depends on the one before it, so a dropped delta would stall
    /// every later delta on Origin. The queued deltas leave the device on the
    /// next sync, and their acknowledgements remove them locally.
    ///
    /// `sync` is the sync gate's decision for the document. A document the
    /// gate keeps local queues no delete delta, as its other writes queue none.
    ///
    /// A collection with no document returns `UndefinedObject`.
    pub fn purge_document(
        &mut self,
        collection: &str,
        doc_id: &str,
        sync: bool,
        memory: ScopedMemory,
    ) -> Result<PreparedCrdtUnit, LiteError> {
        if !self.states.contains_key(collection) {
            return Err(LiteError::from(nodedb_crdt::CrdtError::UnknownCollection(
                collection.to_string(),
            )));
        }
        if self.local_only {
            return self.prepare_unit(collection, &[(doc_id, CrdtUnitWrite::Delete)], sync, memory);
        }
        let mut unit = self.prepare_unit(collection, &[], sync, memory)?;
        unit.valid = false;
        if unit.sync {
            let peer_id = Self::collection_peer_id(self.peer_id, collection);
            let update = match &unit.backing {
                PreparedBacking::Crdt {
                    sync_state: Some(sync_state),
                    ..
                } => purge_update(collection, doc_id, sync_state, peer_id)?,
                _ => None,
            };
            if let Some(update) = update {
                unit.reserve(update.len().saturating_mul(2).saturating_add(512))?;
                let (before, after) = {
                    let sync_state = match &unit.backing {
                        PreparedBacking::Crdt {
                            sync_state: Some(sync_state),
                            ..
                        } => sync_state,
                        _ => {
                            return Err(LiteError::BadRequest {
                                detail: format!(
                                    "CRDT candidate '{}' is missing its sync-authoring state",
                                    unit.collection
                                ),
                            });
                        }
                    };
                    let before = sync_state.local_op_counter();
                    sync_state
                        .import_local(&update)
                        .map_err(|error| LiteError::crdt("purge clear import", error))?;
                    (before, sync_state.local_op_counter())
                };
                self.stage_local_range(&mut unit, doc_id, before, after, "purge delta export")?;
            }
            let view_update = match &unit.backing {
                PreparedBacking::Crdt { state, .. } if state.row_exists(collection, doc_id) => {
                    let local_peer = Self::local_only_peer_id(self.peer_id, collection);
                    purge_update(collection, doc_id, state, local_peer)?
                }
                _ => None,
            };
            if let Some(update) = view_update {
                unit.reserve(update.len().saturating_add(256))?;
                if let PreparedBacking::Crdt { state, .. } = &unit.backing {
                    state
                        .import_local(&update)
                        .map_err(|error| LiteError::crdt("purge view clear import", error))?;
                }
            }
        } else {
            let local_peer = Self::local_only_peer_id(self.peer_id, collection);
            let update = match &unit.backing {
                PreparedBacking::Crdt { state, .. } => {
                    purge_update(collection, doc_id, state, local_peer)?
                }
                PreparedBacking::Local(_) => None,
            };
            if let Some(update) = update {
                unit.reserve(update.len().saturating_mul(2).saturating_add(512))?;
                if let PreparedBacking::Crdt { state, .. } = &unit.backing {
                    state
                        .import_local(&update)
                        .map_err(|error| LiteError::crdt("purge clear import", error))?;
                }
            }
        }
        unit.track_row(doc_id.to_owned())?;
        unit.valid = true;
        Ok(unit)
    }
}

#[cfg(all(test, feature = "sql"))]
mod tests {
    use loro::LoroValue;

    use super::CrdtEngine;
    use crate::engine::crdt::CrdtWriteKind;
    use crate::error::LiteError;
    use crate::query::engine::{test_governor, test_scoped_memory};

    fn memory() -> nodedb_mem::ScopedMemory {
        test_scoped_memory(&test_governor(), nodedb_mem::EngineId::Crdt)
    }

    fn secret() -> LoroValue {
        LoroValue::String("purged-secret".into())
    }

    #[test]
    fn a_local_only_purge_removes_the_row_and_its_key() {
        let mut engine = CrdtEngine::new(4).unwrap();
        engine.set_local_only(true);
        engine.upsert("docs", "a", &[("v", secret())]).unwrap();
        engine
            .upsert("docs", "b", &[("v", LoroValue::I64(1))])
            .unwrap();
        let plan = engine.plan_persistence().unwrap();
        engine.mark_persisted(plan.iter().map(|write| write.persisted()));

        let unit = engine.purge_document("docs", "a", true, memory()).unwrap();
        assert_eq!(unit.changed_ids().collect::<Vec<_>>(), ["a"]);
        let commit = engine.plan_prepared_persistence(unit).unwrap();
        let write = commit.state_write().expect("rows write");
        assert!(matches!(write.kind, CrdtWriteKind::Rows { .. }));
        assert_eq!(write.rows.len(), 1);
        assert!(write.rows[0].body.is_none());
        drop(engine.publish_unit(commit));

        let state = engine.state("docs").unwrap();
        assert_eq!(state.row_ids("docs"), vec!["b".to_string()]);
        let snapshot = engine.export_snapshot("docs").unwrap();
        assert!(
            !snapshot
                .windows(b"purged-secret".len())
                .any(|w| w == b"purged-secret"),
            "the rebuilt document holds no old value"
        );
        assert_eq!(engine.pending_count(), 0);
    }

    fn holds(bytes: &[u8], needle: &str) -> bool {
        bytes
            .windows(needle.len())
            .any(|window| window == needle.as_bytes())
    }

    #[test]
    fn a_sync_purge_keeps_queued_deltas_and_accepts_older_origin_deltas() {
        let mut engine = CrdtEngine::new(4).unwrap();
        engine.upsert("docs", "a", &[("v", secret())]).unwrap();
        engine
            .upsert("docs", "b", &[("v", LoroValue::I64(1))])
            .unwrap();
        let queued_before: Vec<u64> = engine
            .pending_deltas()
            .iter()
            .map(|delta| delta.mutation_id)
            .collect();
        // Origin holds the writes so far and edits `b` before it sees the purge.
        let mut origin = CrdtEngine::new(99).unwrap();
        for delta in engine.pending_deltas().to_vec() {
            origin
                .import_remote(&delta.collection, &delta.delta_bytes)
                .unwrap();
        }
        let origin_version = origin.state("docs").unwrap().oplog_version_vector();
        origin
            .upsert("docs", "b", &[("v", LoroValue::I64(2))])
            .unwrap();
        let origin_edit = origin.export_delta_from("docs", &origin_version).unwrap();

        let unit = engine.purge_document("docs", "a", true, memory()).unwrap();
        let commit = engine.plan_prepared_persistence(unit).unwrap();
        drop(engine.publish_unit(commit));

        let queued: Vec<u64> = engine
            .pending_deltas()
            .iter()
            .map(|delta| delta.mutation_id)
            .collect();
        for id in &queued_before {
            assert!(
                queued.contains(id),
                "a queued delta stays until Origin acknowledges it"
            );
        }
        assert_eq!(
            queued.len(),
            queued_before.len() + 1,
            "the purge queues its delete"
        );
        assert!(!engine.exists("docs", "a"));

        // An Origin delta rooted before the purge imports and converges.
        engine.import_remote("docs", &origin_edit).unwrap();
        assert_eq!(engine.read_field("docs", "b", "v"), Some(LoroValue::I64(2)));
        let purge_delta = engine.pending_deltas().last().unwrap().clone();
        origin
            .import_remote(&purge_delta.collection, &purge_delta.delta_bytes)
            .unwrap();
        assert!(!origin.exists("docs", "a"));
        assert_eq!(origin.read_field("docs", "b", "v"), Some(LoroValue::I64(2)));
    }

    #[test]
    fn a_sync_purge_then_compaction_stores_no_nested_value() {
        let seed = loro::LoroDoc::new();
        seed.set_peer_id(77).unwrap();
        let root = seed.get_map("docs");
        let row = root.insert_container("a", loro::LoroMap::new()).unwrap();
        row.insert("title", "secret-scalar").unwrap();
        let meta = row.insert_container("meta", loro::LoroMap::new()).unwrap();
        meta.insert("note", "secret-nested-map").unwrap();
        let deep = meta.insert_container("deep", loro::LoroMap::new()).unwrap();
        deep.insert("leaf", "secret-deep-leaf").unwrap();
        let blocks = row
            .insert_container("blocks", loro::LoroMovableList::new())
            .unwrap();
        let block = blocks.insert_container(0, loro::LoroMap::new()).unwrap();
        block.insert("t", "secret-block").unwrap();
        let tags = row.insert_container("tags", loro::LoroList::new()).unwrap();
        tags.insert(0, "secret-list-item").unwrap();
        let body = row.insert_container("body", loro::LoroText::new()).unwrap();
        body.insert(0, "secret-text").unwrap();
        root.insert_container("b", loro::LoroMap::new())
            .unwrap()
            .insert("kept", "kept-value")
            .unwrap();
        seed.commit();
        let snapshot = seed.export(loro::ExportMode::Snapshot).unwrap();

        let mut engine = CrdtEngine::new(4).unwrap();
        engine.import_snapshot("docs", &snapshot).unwrap();
        let unit = engine.purge_document("docs", "a", true, memory()).unwrap();
        let delete = unit.pending_deltas().to_vec();
        assert_eq!(delete.len(), 1);
        for secret in ["secret-scalar", "secret-block", "secret-text"] {
            assert!(
                !holds(&delete[0].delta_bytes, secret),
                "the delete delta carries '{secret}'"
            );
        }
        let commit = engine.plan_prepared_persistence(unit).unwrap();
        drop(engine.publish_unit(commit));
        assert!(!engine.exists("docs", "a"));
        assert!(engine.exists("docs", "b"));

        // The compaction `TemporalPurgeCrdt` runs once Origin has the purge.
        engine.compact_history().unwrap();
        let stored = engine.export_snapshot("docs").unwrap();
        assert!(holds(&stored, "kept-value"), "the scan reads the snapshot");
        for secret in [
            "secret-scalar",
            "secret-nested-map",
            "secret-deep-leaf",
            "secret-block",
            "secret-list-item",
            "secret-text",
        ] {
            assert!(!holds(&stored, secret), "the snapshot keeps '{secret}'");
        }
    }

    #[test]
    fn a_gated_sync_purge_queues_no_delete_delta() {
        let mut engine = CrdtEngine::new(4).unwrap();
        engine.upsert("docs", "a", &[("v", secret())]).unwrap();
        let queued = engine.pending_count();
        let unit = engine.purge_document("docs", "a", false, memory()).unwrap();
        assert!(unit.pending_deltas().is_empty());
        let commit = engine.plan_prepared_persistence(unit).unwrap();
        drop(engine.publish_unit(commit));
        assert!(!engine.exists("docs", "a"));
        assert_eq!(
            engine.pending_count(),
            queued,
            "no delete delta joins the queue"
        );
    }

    #[test]
    fn purging_in_an_absent_collection_is_an_undefined_object() {
        let mut engine = CrdtEngine::new(4).unwrap();
        let Err(error) = engine.purge_document("none", "a", true, memory()) else {
            panic!("purge in an absent collection must fail");
        };
        assert!(
            matches!(error, LiteError::UndefinedObject { .. }),
            "{error:?}"
        );
    }
}
