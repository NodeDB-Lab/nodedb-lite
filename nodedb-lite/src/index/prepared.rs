// SPDX-License-Identifier: Apache-2.0

//! Private document entries publish after their durable batch commits.

use std::collections::BTreeSet;

use nodedb_crs::CrsContext;
use nodedb_types::{Namespace, Value};

use super::catalog::IndexEngine;
use super::key;
use super::maintain::{IndexWriteOp, plan_index_ops, unique_candidates};
use super::store::{IndexCatalog, IndexFlush, IndexState};
use crate::error::LiteError;
use crate::storage::engine::WriteOp;

struct PreparedRowEntries {
    posting_key: (String, String),
    tombstone_key: (String, String),
    entries: BTreeSet<Vec<u8>>,
    operations: Vec<IndexWriteOp>,
    tombstoned: bool,
}

pub(crate) struct PreparedDocumentIndexes {
    rows: Vec<PreparedRowEntries>,
    writes: Vec<WriteOp>,
    flushed: IndexFlush,
}

impl IndexCatalog {
    /// Stage selected source collections under the CRDT lock that plans their native state.
    /// Acknowledge the returned receipt only after the source batch commits.
    pub(crate) fn stage_document_prerequisites(
        &self,
        collections: &[String],
        ops: &mut Vec<WriteOp>,
    ) -> IndexFlush {
        let prefixes: Vec<_> = collections
            .iter()
            .map(|collection| {
                (
                    key::collection_defs_prefix(collection),
                    key::collection_prefix(collection),
                )
            })
            .collect();
        self.lock().stage_dirty(ops, |key| {
            prefixes.iter().any(|(definitions, entries)| {
                key.starts_with(definitions) || key.starts_with(entries)
            })
        })
    }

    /// Hold document admission and `durable_ddl` for reading through publication.
    /// Supply final materialized rows, including preserved native-container fields.
    ///
    /// `keeps_history` marks the write's collection as one whose history
    /// outlives a delete. Only there does a deleted row stay out of the
    /// indexes until a document write revives it.
    pub(crate) fn prepare_document_changes(
        &self,
        collection: &str,
        rows: &[(&str, Option<Value>)],
        keeps_history: bool,
        read_current: impl Fn(&str) -> Result<Option<Value>, LiteError>,
    ) -> Result<PreparedDocumentIndexes, LiteError> {
        let crs = self.crs_context();
        let (prepared, candidates) = {
            let state = self.lock();
            let candidates =
                unique_candidates(&state, collection, IndexEngine::Document, rows, &crs)?;
            (
                stage_rows(&state, collection, rows, keeps_history, &crs),
                candidates,
            )
        };
        for candidate in candidates {
            if read_current(&candidate.other)?.is_some_and(|row| candidate.held_by(&row, &crs)) {
                return Err(candidate.violation());
            }
        }
        Ok(prepared)
    }

    /// Stage the entries of rows Origin already judged against every constraint.
    ///
    /// No unique check runs, so each entry follows its merged row. A local
    /// row that holds the same value keeps its own entry until Origin's
    /// rejection of its delta removes the row.
    pub(crate) fn prepare_authoritative_document_changes(
        &self,
        collection: &str,
        rows: &[(&str, Option<Value>)],
        keeps_history: bool,
    ) -> PreparedDocumentIndexes {
        let crs = self.crs_context();
        let state = self.lock();
        stage_rows(&state, collection, rows, keeps_history, &crs)
    }

    pub(crate) fn publish_document_changes(&self, prepared: PreparedDocumentIndexes) {
        {
            let mut state = self.lock();
            for row in prepared.rows {
                for operation in row.operations {
                    match operation {
                        IndexWriteOp::Put(key) => {
                            state.entries.insert(key);
                        }
                        IndexWriteOp::Delete(key) => {
                            state.entries.remove(&key);
                        }
                    }
                }
                if row.entries.is_empty() {
                    state.postings.remove(&row.posting_key);
                } else {
                    state.postings.insert(row.posting_key, row.entries);
                }
                if row.tombstoned {
                    state.tombstoned.insert(row.tombstone_key);
                } else {
                    state.tombstoned.remove(&row.tombstone_key);
                }
            }
        }
        self.mark_flushed(prepared.flushed);
    }
}

/// The entry changes and durable writes that move `rows` to their new contents.
///
/// A delete tombstones its row only when `keeps_history` is set. Elsewhere a
/// delete removes the CRDT row, so a later write to the id makes a new row.
fn stage_rows(
    state: &IndexState,
    collection: &str,
    rows: &[(&str, Option<Value>)],
    keeps_history: bool,
    crs: &CrsContext<'_>,
) -> PreparedDocumentIndexes {
    let defs = state.defs_on(collection, IndexEngine::Document);
    let definitions_prefix = key::collection_defs_prefix(collection);
    let entries_prefix = key::collection_prefix(collection);
    let mut writes = Vec::new();
    // Dropped definitions and entries must persist despite their absence from `defs`.
    let flushed = state.stage_dirty(&mut writes, |key| {
        key.starts_with(&definitions_prefix) || key.starts_with(&entries_prefix)
    });
    let mut prepared = Vec::with_capacity(rows.len());
    for (id, row) in rows {
        let posting_key = (collection.to_owned(), (*id).to_owned());
        let mut entries = state
            .postings
            .get(&posting_key)
            .cloned()
            .unwrap_or_default();
        let operations = plan_index_ops(&defs, id, &entries, row.as_ref(), crs);
        for operation in &operations {
            match operation {
                IndexWriteOp::Put(key) => {
                    entries.insert(key.clone());
                    writes.push(WriteOp::Put {
                        ns: Namespace::Meta,
                        key: key.clone(),
                        value: Vec::new(),
                    });
                }
                IndexWriteOp::Delete(key) => {
                    entries.remove(key);
                    writes.push(WriteOp::Delete {
                        ns: Namespace::Meta,
                        key: key.clone(),
                    });
                }
            }
        }
        prepared.push(PreparedRowEntries {
            tombstone_key: posting_key.clone(),
            posting_key,
            entries,
            operations,
            tombstoned: keeps_history && row.is_none(),
        });
    }
    PreparedDocumentIndexes {
        rows: prepared,
        writes,
        flushed,
    }
}

impl PreparedDocumentIndexes {
    pub(crate) fn take_writes(&mut self) -> Vec<WriteOp> {
        std::mem::take(&mut self.writes)
    }

    /// The index entries this change removes.
    pub(crate) fn removed_entries(&self) -> u64 {
        let removed = self
            .rows
            .iter()
            .flat_map(|row| &row.operations)
            .filter(|operation| matches!(operation, IndexWriteOp::Delete(_)))
            .count();
        u64::try_from(removed).unwrap_or(u64::MAX)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::index::{IndexDef, canonical_field};
    use crate::storage::engine::StorageEngine;
    use crate::storage::pagedb_storage::PagedbStorageMem;
    use std::collections::HashMap;
    use std::sync::Arc;

    fn row(email: &str) -> Value {
        Value::Object(HashMap::from([(
            "email".into(),
            Value::String(email.into()),
        )]))
    }

    fn catalog() -> IndexCatalog {
        let catalog = IndexCatalog::new();
        let (path, is_array) = canonical_field("email");
        catalog
            .install(
                Arc::new(IndexDef {
                    name: "email".into(),
                    collection: "docs".into(),
                    path,
                    unique: true,
                    case_insensitive: false,
                    is_array,
                    predicate: None,
                    engine: IndexEngine::Document,
                }),
                [("a".into(), row("a@x")), ("b".into(), row("b@x"))],
            )
            .unwrap();
        catalog
    }

    #[test]
    fn unique_refusal_preserves_resident_entries_and_dirty_state() {
        let catalog = catalog();
        let before = catalog.lock().entries.clone();
        let mut dirty = Vec::new();
        catalog.stage_flush(&mut dirty);
        assert!(matches!(
            catalog.prepare_document_changes("docs", &[("b", Some(row("a@x")))], true, |id| {
                Ok((id == "a").then(|| row("a@x")))
            }),
            Err(LiteError::UniqueViolation { .. })
        ));
        assert_eq!(catalog.lock().entries, before);
        let mut after = Vec::new();
        catalog.stage_flush(&mut after);
        assert_eq!(dirty.len(), after.len());
    }

    #[test]
    fn discarded_candidate_preserves_entries_and_committed_candidate_clears_dirty_writes() {
        let catalog = catalog();
        let flush = catalog.stage_flush(&mut Vec::new());
        catalog.mark_flushed(flush);
        let before = catalog.lock().entries.clone();
        let rows = [("a", Some(row("new@x")))];
        let candidate = catalog
            .prepare_document_changes("docs", &rows, true, |_| Ok(None))
            .unwrap();
        assert_eq!(catalog.lock().entries, before);
        drop(candidate);
        assert_eq!(catalog.lock().entries, before);
        let mut candidate = catalog
            .prepare_document_changes("docs", &rows, true, |_| Ok(None))
            .unwrap();
        assert!(!candidate.take_writes().is_empty());
        catalog.publish_document_changes(candidate);
        assert_ne!(catalog.lock().entries, before);
        let mut dirty = Vec::new();
        catalog.stage_flush(&mut dirty);
        assert!(dirty.is_empty());
    }

    #[test]
    fn staged_rows_exchange_unique_values_before_publication() {
        let catalog = catalog();
        let rows = [("a", Some(row("b@x"))), ("b", Some(row("a@x")))];
        let candidate = catalog
            .prepare_document_changes("docs", &rows, true, |_| Ok(None))
            .unwrap();
        catalog.publish_document_changes(candidate);
        assert!(!catalog.lock().entries.is_empty());
    }

    #[test]
    fn unrelated_catalog_changes_survive_prepared_publication() {
        let catalog = catalog();
        let mut candidate = catalog
            .prepare_document_changes("docs", &[("a", Some(row("new@x")))], true, |_| Ok(None))
            .unwrap();
        candidate.take_writes();
        let (path, is_array) = canonical_field("email");
        catalog
            .install(
                Arc::new(IndexDef {
                    name: "unrelated".into(),
                    collection: "kv".into(),
                    path,
                    unique: false,
                    case_insensitive: false,
                    is_array,
                    predicate: None,
                    engine: IndexEngine::KeyValue,
                }),
                [("other".into(), row("other@x"))],
            )
            .unwrap();
        catalog
            .resync("docs", ["b"], |_| Ok(Some(row("changed@x"))))
            .expect("resync");
        let unrelated = catalog.lock().postings[&("kv".into(), "other".into())].clone();
        catalog.publish_document_changes(candidate);
        assert_eq!(
            catalog.lock().postings[&("kv".into(), "other".into())],
            unrelated
        );
        assert!(catalog.def_named("unrelated").is_some());
        let mut dirty = Vec::new();
        catalog.stage_flush(&mut dirty);
        assert!(!dirty.is_empty());
    }

    #[tokio::test]
    async fn prepared_source_persists_dropped_definitions_and_entries_before_reload() {
        let storage = PagedbStorageMem::open_in_memory().await.unwrap();
        // Establish the existing key format before storing the initial catalog.
        IndexCatalog::new()
            .load(&storage, crate::storage::access::StoreAccess::ReadWrite)
            .await
            .unwrap();
        let catalog = catalog();
        let mut writes = Vec::new();
        let flush = catalog.stage_flush(&mut writes);
        storage.batch_write(&writes).await.unwrap();
        catalog.mark_flushed(flush);
        let definition_key = key::def_key("docs", "email");
        let entries_prefix = key::collection_prefix("docs");
        assert!(
            storage
                .get(Namespace::Meta, &definition_key)
                .await
                .unwrap()
                .is_some()
        );
        assert!(
            !storage
                .scan_prefix(Namespace::Meta, &entries_prefix)
                .await
                .unwrap()
                .is_empty()
        );

        catalog
            .drop_index(
                &storage,
                &crate::engine::fts::critical::CriticalCommits::default(),
                "email",
            )
            .await
            .unwrap()
            .unwrap();
        // Document DDL remains pending until a source commit or explicit flush.
        assert!(
            storage
                .get(Namespace::Meta, &definition_key)
                .await
                .unwrap()
                .is_some()
        );
        let mut candidate = catalog
            .prepare_document_changes("docs", &[("a", Some(row("changed@x")))], true, |_| Ok(None))
            .unwrap();
        storage.batch_write(&candidate.take_writes()).await.unwrap();
        catalog.publish_document_changes(candidate);

        let reopened = IndexCatalog::new();
        assert!(
            !reopened
                .load(&storage, crate::storage::access::StoreAccess::ReadWrite)
                .await
                .unwrap()
                .rebuild_all
        );
        assert!(reopened.def_named("email").is_none());
        assert!(reopened.lock().entries.is_empty());
        assert!(
            storage
                .get(Namespace::Meta, &definition_key)
                .await
                .unwrap()
                .is_none()
        );
        assert!(
            storage
                .scan_prefix(Namespace::Meta, &entries_prefix)
                .await
                .unwrap()
                .is_empty()
        );
        let mut pending = Vec::new();
        catalog.stage_flush(&mut pending);
        assert!(pending.is_empty());
    }

    #[test]
    fn dropped_collection_keys_do_not_capture_neighboring_collections() {
        let catalog = catalog();
        let (path, is_array) = canonical_field("email");
        let other = Arc::new(IndexDef {
            name: "neighbor".into(),
            collection: "docs:other".into(),
            path,
            unique: false,
            case_insensitive: false,
            is_array,
            predicate: None,
            engine: IndexEngine::KeyValue,
        });
        catalog
            .install(other, [("n".into(), row("neighbor@x"))])
            .unwrap();
        let flush = catalog.stage_flush(&mut Vec::new());
        catalog.mark_flushed(flush);
        {
            let mut state = catalog.lock();
            state.remove_def("email").unwrap();
            state.remove_def("neighbor").unwrap();
        }
        let neighbor_definition = key::def_key("docs:other", "neighbor");
        let neighbor_entries = key::collection_prefix("docs:other");
        let mut candidate = catalog
            .prepare_document_changes("docs", &[("a", Some(row("changed@x")))], true, |_| Ok(None))
            .unwrap();
        let writes = candidate.take_writes();
        assert!(!writes.is_empty());
        for write in writes {
            let WriteOp::Delete { ns, key } = write else {
                panic!("dropped document index emits only deletions");
            };
            assert_eq!(ns, Namespace::Meta);
            assert_ne!(key, neighbor_definition);
            assert!(!key.starts_with(&neighbor_entries));
        }
        catalog.publish_document_changes(candidate);
        let state = catalog.lock();
        assert!(state.dirty.contains_key(&neighbor_definition));
        assert!(
            state
                .dirty
                .keys()
                .any(|key| key.starts_with(&neighbor_entries))
        );
        assert!(
            state
                .dirty
                .keys()
                .all(|key| { key.starts_with(&neighbor_entries) || key == &neighbor_definition })
        );
    }

    #[test]
    fn document_prerequisites_keep_unselected_and_newer_definition_changes_dirty() {
        let catalog = catalog();
        let definition = catalog.def_named("email").unwrap();
        let neighbor = Arc::new(IndexDef {
            name: "neighbor".into(),
            collection: "docs:other".into(),
            engine: IndexEngine::KeyValue,
            ..definition.as_ref().clone()
        });
        catalog
            .install(Arc::clone(&neighbor), [("n".into(), row("neighbor@x"))])
            .unwrap();
        let flush = catalog.stage_flush(&mut Vec::new());
        catalog.mark_flushed(flush);
        {
            let mut state = catalog.lock();
            state.remove_def("email").unwrap();
            state.put_def(neighbor).unwrap();
        }
        let definition_key = key::def_key("docs", "email");
        let neighbor_key = key::def_key("docs:other", "neighbor");
        let before_entries = catalog.lock().entries.clone();
        let mut writes = Vec::new();
        let receipt = catalog.stage_document_prerequisites(&["docs".into()], &mut writes);
        assert_eq!(catalog.lock().entries, before_entries);
        assert!(writes.iter().any(|write| {
            matches!(write, WriteOp::Delete { key, .. } if key == &definition_key)
        }));
        assert!(
            writes.iter().all(|write| {
                matches!(write, WriteOp::Delete { key, .. } if key != &neighbor_key)
            })
        );

        // A later definition write must retain its newer revision after acknowledgement.
        catalog.lock().put_def(definition).unwrap();
        catalog.mark_flushed(receipt);
        let state = catalog.lock();
        assert_eq!(state.dirty.len(), 2);
        assert!(state.dirty[&definition_key].value.is_some());
        assert!(state.dirty[&neighbor_key].value.is_some());
        assert_eq!(state.entries, before_entries);
    }
}
