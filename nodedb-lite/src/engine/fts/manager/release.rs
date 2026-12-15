// SPDX-License-Identifier: Apache-2.0

//! Release of document ids no text index holds.
//!
//! The surrogate maps are global: one doc id maps to one surrogate across every
//! collection. A surrogate stays mapped while any index holds it live or in its
//! history, while an unpublished statement of the open commit stages it, or
//! while an unpublished collection rebuild reserved it.
//! Release removes the id from both maps, so the next checkpoint drops it.
//! Released numbers are never reused, because `next_surrogate` only grows.

use std::collections::HashSet;
use std::sync::Weak;

use nodedb_fts::backend::{FtsBackend, FtsHistoryRead};
use nodedb_types::Surrogate;

use super::registry::{FtsCollectionManager, fts_err};
use crate::engine::fts::FtsIndexKey;
use crate::error::LiteError;

impl FtsCollectionManager {
    /// Release the id mapping of each surrogate in `candidates` that nothing holds.
    pub(super) fn release_unheld(&mut self, mut candidates: HashSet<u32>) -> Result<(), LiteError> {
        candidates.retain(|surrogate| self.surrogate_to_id.contains_key(surrogate));
        if candidates.is_empty() {
            return Ok(());
        }
        self.staged.retain(|stage| stage.strong_count() != 0);
        for stage in self.staged.iter().filter_map(Weak::upgrade) {
            candidates.retain(|surrogate| !stage.referenced.contains(surrogate));
        }
        for reserved in self.reserved.values() {
            candidates.retain(|surrogate| !reserved.contains(surrogate));
        }
        self.retain_unheld(&mut candidates)?;
        let mut released = HashSet::with_capacity(candidates.len());
        for surrogate in candidates {
            if let Some(id) = self.surrogate_to_id.remove(&surrogate) {
                self.id_to_surrogate.remove(&id);
                released.insert(id);
            }
        }
        if !released.is_empty() {
            self.origin_surrogate_to_doc_id
                .retain(|_, id| !released.contains(id));
            self.mark_surrogates_dirty();
        }
        Ok(())
    }

    /// Every surrogate the indexes `selected` admits hold in a posting or a history row.
    pub(super) fn surrogates_of_indexes(
        &self,
        selected: impl Fn(&FtsIndexKey) -> bool,
    ) -> Result<HashSet<u32>, LiteError> {
        let mut surrogates = HashSet::new();
        for (key, index) in self.indices.iter().filter(|(key, _)| selected(key)) {
            index
                .memtable()
                .with_scope_postings(0, 0, key.scope(), |postings| {
                    for list in postings.values() {
                        surrogates.extend(list.iter().map(|posting| posting.doc_id.0));
                    }
                });
            let backend = index.backend();
            backend
                .scan_ended(&mut |row| {
                    surrogates.insert(row.surrogate.0);
                })
                .map_err(|error| fts_err(key.collection(), error))?;
            backend
                .scan_live(&mut |row| {
                    surrogates.insert(row.surrogate.0);
                })
                .map_err(|error| fts_err(key.collection(), error))?;
        }
        Ok(surrogates)
    }

    /// Release every mapped id that no index holds.
    ///
    /// A restore runs it, because the checkpoint keeps no text history.
    /// Postings settle most ids in one pass. Point reads settle the rest.
    pub(super) fn release_all_unheld(&mut self) -> Result<(), LiteError> {
        let held = self.surrogates_of_indexes(|_| true)?;
        let candidates = self
            .surrogate_to_id
            .keys()
            .filter(|surrogate| !held.contains(surrogate))
            .copied()
            .collect();
        self.release_unheld(candidates)
    }

    /// Keep in `candidates` only the surrogates no index holds live or in its history.
    ///
    /// Live text and live starts are point reads. Ended versions need one scan per
    /// index, so the scans run only for candidates the point reads leave.
    fn retain_unheld(&self, candidates: &mut HashSet<u32>) -> Result<(), LiteError> {
        for (key, index) in &self.indices {
            if candidates.is_empty() {
                return Ok(());
            }
            let backend = index.backend();
            let mut held = Vec::new();
            for &surrogate in candidates.iter() {
                let live = backend
                    .read_doc_length(0, 0, key.scope(), Surrogate(surrogate))
                    .map_err(|error| fts_err(key.collection(), error))?
                    .is_some();
                let started = live
                    || backend
                        .live_from(0, 0, key.scope(), Surrogate(surrogate))
                        .map_err(|error| fts_err(key.collection(), error))?
                        .is_some();
                if started {
                    held.push(surrogate);
                }
            }
            for surrogate in held {
                candidates.remove(&surrogate);
            }
        }
        for (key, index) in &self.indices {
            if candidates.is_empty() {
                return Ok(());
            }
            let mut held = Vec::new();
            index
                .backend()
                .scan_ended(&mut |row| {
                    if candidates.contains(&row.surrogate.0) {
                        held.push(row.surrogate.0);
                    }
                })
                .map_err(|error| fts_err(key.collection(), error))?;
            for surrogate in held {
                candidates.remove(&surrogate);
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use nodedb_types::Value;

    use super::super::registry::test_governor;
    use super::super::stamp::TextStamp;
    use super::*;

    fn row(text: &str) -> Value {
        Value::Object(HashMap::from([(
            "body".to_owned(),
            Value::String(text.to_owned()),
        )]))
    }

    fn write(
        manager: &mut FtsCollectionManager,
        collection: &str,
        id: &str,
        body: Option<Value>,
        ordinal: i64,
    ) {
        let (prepared, _) = manager
            .prepare_collection_documents(collection, &[(id, body)], TextStamp::kept(ordinal))
            .expect("prepare");
        manager
            .publish_collection_documents(prepared)
            .expect("publish");
    }

    #[test]
    fn an_unversioned_delete_releases_the_id() {
        let mut manager = FtsCollectionManager::new(test_governor());
        write(
            &mut manager,
            "docs",
            "a",
            Some(row("alpha")),
            nodedb_fts::UNVERSIONED,
        );
        write(
            &mut manager,
            "docs",
            "b",
            Some(row("beta")),
            nodedb_fts::UNVERSIONED,
        );
        let next = manager.next_surrogate;
        write(&mut manager, "docs", "a", None, nodedb_fts::UNVERSIONED);

        assert!(manager.lookup_surrogate("a").is_none());
        assert!(!manager.surrogate_to_id.values().any(|id| id == "a"));
        assert!(manager.lookup_surrogate("b").is_some());
        assert_eq!(manager.next_surrogate, next, "the counter never moves back");

        write(
            &mut manager,
            "docs",
            "a",
            Some(row("gamma")),
            nodedb_fts::UNVERSIONED,
        );
        let again = manager.lookup_surrogate("a").expect("a fresh surrogate");
        assert_eq!(again.0, next, "a released number is never reused");
    }

    #[test]
    fn another_collection_keeps_the_id_mapped() {
        let mut manager = FtsCollectionManager::new(test_governor());
        write(
            &mut manager,
            "docs",
            "a",
            Some(row("alpha")),
            nodedb_fts::UNVERSIONED,
        );
        write(
            &mut manager,
            "notes",
            "a",
            Some(row("beta")),
            nodedb_fts::UNVERSIONED,
        );
        let surrogate = manager.lookup_surrogate("a").expect("mapped");
        write(&mut manager, "docs", "a", None, nodedb_fts::UNVERSIONED);

        assert_eq!(manager.lookup_surrogate("a"), Some(surrogate));
        write(&mut manager, "notes", "a", None, nodedb_fts::UNVERSIONED);
        assert!(manager.lookup_surrogate("a").is_none());
    }

    #[test]
    fn history_keeps_the_id_until_the_purge_drops_it() {
        let mut manager = FtsCollectionManager::new(test_governor());
        write(&mut manager, "docs", "a", Some(row("alpha")), 10);
        write(&mut manager, "docs", "a", None, 20);
        assert!(
            manager.lookup_surrogate("a").is_some(),
            "the ended version holds the id"
        );

        manager
            .purge_versions_below(&|collection| (collection == "docs").then_some(15), i64::MIN)
            .expect("purge below the end");
        assert!(
            manager.lookup_surrogate("a").is_some(),
            "the version ended at 20 stays"
        );

        manager
            .purge_versions_below(&|collection| (collection == "docs").then_some(25), i64::MIN)
            .expect("purge");
        assert!(manager.lookup_surrogate("a").is_none());
    }

    #[test]
    fn a_later_statement_of_the_commit_keeps_the_id_mapped() {
        let mut manager = FtsCollectionManager::new(test_governor());
        write(
            &mut manager,
            "docs",
            "a",
            Some(row("alpha")),
            nodedb_fts::UNVERSIONED,
        );
        let surrogate = manager.lookup_surrogate("a").expect("mapped");
        let (delete, _) = manager
            .prepare_collection_documents("docs", &[("a", None)], TextStamp::UNVERSIONED)
            .expect("prepare delete");
        let (insert, _) = manager
            .prepare_collection_documents(
                "notes",
                &[("a", Some(row("beta")))],
                TextStamp::UNVERSIONED,
            )
            .expect("prepare insert");
        manager
            .publish_collection_documents(delete)
            .expect("publish delete");
        assert_eq!(manager.lookup_surrogate("a"), Some(surrogate));
        manager
            .publish_collection_documents(insert)
            .expect("publish insert");
        let hits = manager
            .search("notes", "", "beta", 10, &Default::default())
            .expect("search");
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].doc_id, "a");
    }
    #[test]
    fn a_dropped_collection_releases_the_ids_only_it_holds() {
        let mut manager = FtsCollectionManager::new(test_governor());
        write(&mut manager, "docs", "shared", Some(row("alpha")), 10);
        write(&mut manager, "docs", "own", Some(row("beta")), 10);
        write(&mut manager, "docs", "own", Some(row("gamma")), 20);
        write(&mut manager, "notes", "shared", Some(row("delta")), 10);
        let shared = manager.lookup_surrogate("shared");
        manager.drop_collection("docs").expect("drop");
        assert!(manager.lookup_surrogate("own").is_none());
        assert_eq!(manager.lookup_surrogate("shared"), shared);
        manager.drop_collection("notes").expect("drop");
        assert!(manager.lookup_surrogate("shared").is_none());
    }

    #[test]
    fn a_rebuild_releases_the_ids_its_replacement_does_not_hold() {
        let mut manager = FtsCollectionManager::new(test_governor());
        write(
            &mut manager,
            "docs",
            "kept",
            Some(row("alpha")),
            nodedb_fts::UNVERSIONED,
        );
        write(
            &mut manager,
            "docs",
            "gone",
            Some(row("beta")),
            nodedb_fts::UNVERSIONED,
        );
        manager.release_for_rebuild("docs").expect("release");
        let record = manager.current_declaration_record("docs");
        let mut candidate = manager.begin_replacement("docs", record).expect("begin");
        let kept = manager.reserve_surrogate("docs", "kept").expect("reserve");
        let textless = manager
            .reserve_surrogate("docs", "textless")
            .expect("reserve");
        candidate
            .index_document_fields(
                "kept",
                kept,
                &HashMap::from([("body".to_owned(), Value::String("alpha".to_owned()))]),
            )
            .expect("index");
        candidate
            .index_document_fields("textless", textless, &HashMap::new())
            .expect("index");
        assert!(
            manager.lookup_surrogate("gone").is_some(),
            "the rebuild keeps it until it publishes"
        );
        manager.publish_replacement(candidate).expect("publish");

        assert_eq!(manager.lookup_surrogate("kept"), Some(kept));
        assert!(manager.lookup_surrogate("gone").is_none());
        assert!(manager.lookup_surrogate("textless").is_none());
        assert!(manager.reserved.is_empty());
        assert!(manager.orphaned.is_empty());
    }
}
