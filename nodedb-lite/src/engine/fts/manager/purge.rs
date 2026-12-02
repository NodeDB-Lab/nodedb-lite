// SPDX-License-Identifier: Apache-2.0

//! Staged erasure of one document's text from one collection.
//!
//! A purge stages one step per index of the collection, the `_geohash` index
//! included. Publication removes the live text with no history, then every
//! history row of the document. The id is then released when no index of any
//! collection holds it. The purge stages before the source batch commits and
//! publishes after it, like any prepared text statement.

use std::sync::Arc;

use super::prepared::PreparedCollectionMutation;
use super::registry::FtsCollectionManager;
use super::stage::Stage;
use crate::error::LiteError;

impl FtsCollectionManager {
    /// Stage the erasure of `doc_id` from every index of `collection`.
    ///
    /// Publish the result with `publish_collection_documents` once the source
    /// batch commits, or drop it to abandon the purge. A document the manager
    /// holds no surrogate for stages nothing. A collection with an unpublished
    /// statement in the open commit refuses the purge. A stale collection
    /// accepts it, so erasure never waits for a rebuild.
    pub(crate) fn purge_document(
        &mut self,
        collection: &str,
        doc_id: &str,
    ) -> Result<PreparedCollectionMutation, LiteError> {
        let pending = self.pending_stages(collection)?;
        let mut stage = Stage::new(self, collection, true, pending);
        if let Some(surrogate) = stage.lookup(doc_id) {
            stage.purge(surrogate);
        }
        let prepared = stage.finish();
        self.staged.push(Arc::downgrade(&prepared.surrogates));
        Ok(prepared)
    }
}

impl PreparedCollectionMutation {
    /// Whether publication changes any text index.
    pub(crate) fn changes_text(&self) -> bool {
        !self.steps.is_empty() || !self.purges.is_empty() || self.installed
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use nodedb_types::text_search::TextSearchParams;
    use nodedb_types::{Surrogate, Value};

    use super::super::index_key;
    use super::super::registry::test_governor;
    use super::super::stamp::TextStamp;
    use super::super::versioned::cut_view_at;
    use super::*;

    fn fields(pairs: &[(&str, &str)]) -> HashMap<String, Value> {
        pairs
            .iter()
            .map(|(field, text)| ((*field).to_owned(), Value::String((*text).to_owned())))
            .collect()
    }

    fn hits(manager: &FtsCollectionManager, collection: &str, field: &str, query: &str) -> usize {
        manager
            .search(collection, field, query, 10, &TextSearchParams::default())
            .expect("search")
            .len()
    }

    /// Whether a cut before, inside, or after the ended version reads `surrogate`'s history.
    fn has_history(manager: &FtsCollectionManager, field: &str, surrogate: Surrogate) -> bool {
        let key = index_key("docs", field);
        [5, 15, 25].into_iter().any(|at| {
            cut_view_at("docs", &manager.indices[&key], &key, at)
                .expect("view")
                .is_some_and(|view| view.hides(surrogate) || view.doc(surrogate).is_some())
        })
    }

    #[test]
    fn a_purge_removes_live_text_history_and_the_id() {
        let mut manager = FtsCollectionManager::new(test_governor());
        let first = fields(&[("title", "alpha"), ("body", "beta")]);
        let second = fields(&[("title", "gamma"), ("body", "delta")]);
        manager
            .index_document_fields_at("docs", "a", &first, TextStamp::kept(10))
            .expect("index");
        manager
            .index_document_fields_at("docs", "a", &second, TextStamp::kept(20))
            .expect("update");
        manager
            .index_field("docs", "_geohash", "a", "u4pruy")
            .expect("geohash");
        manager
            .index_document_fields_at(
                "docs",
                "b",
                &fields(&[("title", "gamma")]),
                TextStamp::kept(10),
            )
            .expect("neighbor");
        let surrogate = manager.lookup_surrogate("a").expect("mapped");
        for field in ["", "title", "body"] {
            assert!(
                has_history(&manager, field, surrogate),
                "history of {field:?}"
            );
        }

        let prepared = manager.purge_document("docs", "a").expect("stage");
        assert_eq!(
            hits(&manager, "docs", "title", "gamma"),
            2,
            "staging changes nothing"
        );
        manager
            .publish_collection_documents(prepared)
            .expect("publish");

        for field in ["", "title", "body"] {
            assert!(
                !has_history(&manager, field, surrogate),
                "history of {field:?}"
            );
        }
        assert_eq!(hits(&manager, "docs", "body", "delta"), 0);
        assert_eq!(hits(&manager, "docs", "_geohash", "u4pruy"), 0);
        assert_eq!(
            hits(&manager, "docs", "title", "gamma"),
            1,
            "the neighbor stays"
        );
        assert!(manager.lookup_surrogate("a").is_none());
        assert!(!manager.surrogate_to_id.values().any(|id| id == "a"));
        assert!(manager.lookup_surrogate("b").is_some());
    }

    #[test]
    fn a_purge_keeps_the_id_another_collection_holds() {
        let mut manager = FtsCollectionManager::new(test_governor());
        manager
            .index_document_fields_at(
                "docs",
                "a",
                &fields(&[("body", "alpha")]),
                TextStamp::kept(10),
            )
            .expect("docs");
        manager
            .index_document_fields_at(
                "notes",
                "a",
                &fields(&[("body", "beta")]),
                TextStamp::kept(10),
            )
            .expect("notes");
        let surrogate = manager.lookup_surrogate("a");

        let prepared = manager.purge_document("docs", "a").expect("stage");
        manager
            .publish_collection_documents(prepared)
            .expect("publish");
        assert_eq!(hits(&manager, "docs", "", "alpha"), 0);
        assert_eq!(hits(&manager, "notes", "", "beta"), 1);
        assert_eq!(manager.lookup_surrogate("a"), surrogate);

        let prepared = manager.purge_document("notes", "a").expect("stage");
        manager
            .publish_collection_documents(prepared)
            .expect("publish");
        assert!(manager.lookup_surrogate("a").is_none());
    }

    #[test]
    fn an_abandoned_purge_changes_nothing() {
        let mut manager = FtsCollectionManager::new(test_governor());
        manager
            .index_document_fields_at(
                "docs",
                "a",
                &fields(&[("body", "alpha")]),
                TextStamp::kept(10),
            )
            .expect("index");
        drop(manager.purge_document("docs", "a").expect("stage"));
        assert_eq!(hits(&manager, "docs", "", "alpha"), 1);
        assert!(manager.lookup_surrogate("a").is_some());
        let prepared = manager.purge_document("docs", "unknown").expect("stage");
        manager
            .publish_collection_documents(prepared)
            .expect("publish");
        assert_eq!(hits(&manager, "docs", "", "alpha"), 1);
    }
}
