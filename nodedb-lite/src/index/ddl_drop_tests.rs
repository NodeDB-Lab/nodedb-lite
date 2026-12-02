// SPDX-License-Identifier: Apache-2.0
//! A collection drop publishes its catalog change and its publication with its commit.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use nodedb_types::value::Value;

use super::*;
use crate::index::IndexEngine;
use crate::index::catalog::canonical_field;
use crate::storage::pagedb_storage::PagedbStorageMem;

const ROUNDS: usize = 20;
const READERS: usize = 2;

fn index_name(round: usize) -> String {
    format!("idx_{round}")
}

fn email_index(round: usize) -> Arc<IndexDef> {
    let (path, is_array) = canonical_field("email");
    Arc::new(IndexDef {
        name: index_name(round),
        collection: format!("users{round}"),
        path,
        unique: false,
        case_insensitive: false,
        is_array,
        predicate: None,
        engine: IndexEngine::Strict,
    })
}

/// Records the commit each round's drop exposes.
struct DropClock {
    round: usize,
    exposed: Arc<Mutex<Vec<Option<u64>>>>,
}

impl PreparedSourcePublication for DropClock {
    fn expose(self, commit: CommitId) -> PublishNotes {
        self.exposed.lock().unwrap()[self.round] = Some(commit.value());
        PublishNotes::new()
    }
    fn abort(self, error: LiteError) -> LiteError {
        error
    }
    fn abandon(self) {}
}

/// A capture holds a dropped index exactly when it pins a commit before the drop.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn racing_captures_see_each_drop_with_its_commit() {
    let storage = Arc::new(PagedbStorageMem::open_in_memory().await.unwrap());
    let registry = CriticalCommits::default();
    let catalog = Arc::new(IndexCatalog::new());
    for round in 0..ROUNDS {
        let row = Value::Object(HashMap::from([(
            "email".to_string(),
            Value::String(format!("{round}@x")),
        )]));
        catalog
            .install(email_index(round), [(format!("row{round}"), row)])
            .unwrap();
    }
    let exposed = Arc::new(Mutex::new(vec![None; ROUNDS]));
    let done = Arc::new(AtomicBool::new(false));
    let readers: Vec<_> = (0..READERS)
        .map(|_| {
            let db = Arc::clone(&storage.db);
            let catalog = Arc::clone(&catalog);
            let done = Arc::clone(&done);
            tokio::spawn(async move {
                let mut captures = Vec::new();
                // Each reader captures once before it checks `done`, so
                // every reader returns at least one capture.
                loop {
                    let stop = done.load(Ordering::SeqCst);
                    let seen = Arc::clone(&catalog);
                    let (read, (pinned, present)) = db
                        .begin_read_owned_with(false, move |commit| {
                            let present: Vec<bool> = (0..ROUNDS)
                                .map(|round| seen.def_named(&index_name(round)).is_some())
                                .collect();
                            (commit, present)
                        })
                        .await
                        .unwrap();
                    drop(read);
                    captures.push((pinned.value(), present));
                    if stop {
                        break;
                    }
                    tokio::task::yield_now().await;
                }
                captures
            })
        })
        .collect();
    for round in 0..ROUNDS {
        catalog
            .drop_collection_with(
                &*storage,
                &registry,
                &format!("users{round}"),
                || async { Ok(Vec::new()) },
                DropClock {
                    round,
                    exposed: Arc::clone(&exposed),
                },
                None,
            )
            .await
            .unwrap();
        assert!(catalog.def_named(&index_name(round)).is_none());
    }
    done.store(true, Ordering::SeqCst);
    let exposed: Vec<u64> = exposed
        .lock()
        .unwrap()
        .iter()
        .map(|commit| commit.expect("every drop exposes its publication"))
        .collect();
    for reader in readers {
        let captures = reader.await.unwrap();
        assert!(!captures.is_empty());
        for (pinned, present) in captures {
            for (round, dropped_at) in exposed.iter().enumerate() {
                assert_eq!(
                    present[round],
                    *dropped_at > pinned,
                    "a capture at commit {pinned} saw index {round} dropped at commit {dropped_at} out of order"
                );
            }
        }
    }
}

/// A drop refused before its commit changes no catalog state and aborts its publication.
#[tokio::test]
async fn a_refused_drop_aborts_its_publication() {
    struct Aborted(Arc<AtomicBool>);
    impl PreparedSourcePublication for Aborted {
        fn expose(self, _commit: CommitId) -> PublishNotes {
            PublishNotes::new()
        }
        fn abort(self, error: LiteError) -> LiteError {
            self.0.store(true, Ordering::SeqCst);
            error
        }
        fn abandon(self) {}
    }

    let storage = PagedbStorageMem::open_in_memory().await.unwrap();
    let registry = CriticalCommits::default();
    registry.fence("refused for the test".into());
    let catalog = IndexCatalog::new();
    catalog
        .install(email_index(0), std::iter::empty::<(String, Value)>())
        .unwrap();
    let aborted = Arc::new(AtomicBool::new(false));
    let result = catalog
        .drop_collection_with(
            &storage,
            &registry,
            "users0",
            || async { Ok(Vec::new()) },
            Aborted(Arc::clone(&aborted)),
            None,
        )
        .await;
    assert!(result.is_err());
    assert!(aborted.load(Ordering::SeqCst));
    assert!(catalog.def_named(&index_name(0)).is_some());
}
