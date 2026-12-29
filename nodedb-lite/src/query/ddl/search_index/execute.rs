// SPDX-License-Identifier: Apache-2.0

//! Declaration tasks retain admission through durable storage and publication.

#[cfg(feature = "fts")]
use std::sync::{Arc, Mutex};

use nodedb_types::result::QueryResult;
#[cfg(feature = "fts")]
use nodedb_types::value::Value;

use super::SearchIndexStatement;
#[cfg(all(feature = "fts", feature = "columnar"))]
use crate::engine::columnar::ColumnarEngine;
#[cfg(feature = "fts")]
use crate::engine::crdt::CrdtEngine;
#[cfg(feature = "fts")]
use crate::engine::fts::FtsState;
#[cfg(feature = "fts")]
use crate::engine::fts::catalog::{SearchDeclaration, persist_declaration};
#[cfg(feature = "fts")]
use crate::engine::fts::coordinator::TextMutationPermit;
#[cfg(feature = "fts")]
use crate::engine::fts::rebuild::build_collection_replacement;
#[cfg(feature = "fts")]
use crate::engine::strict::StrictEngine;
use crate::error::LiteError;
#[cfg(feature = "fts")]
use crate::nodedb::LockExt;
use crate::query::engine::LiteQueryEngine;
use crate::storage::engine::StorageEngine;

#[cfg(feature = "fts")]
struct DeclarationContext<S: StorageEngine> {
    storage: Arc<S>,
    crdt: Arc<Mutex<CrdtEngine>>,
    strict: Arc<StrictEngine<S>>,
    #[cfg(feature = "columnar")]
    columnar: Arc<ColumnarEngine<S>>,
    fts: Arc<FtsState>,
}

impl<S: StorageEngine> LiteQueryEngine<S> {
    pub(in crate::query) async fn handle_search_index(
        &self,
        statement: SearchIndexStatement,
    ) -> Result<QueryResult, LiteError> {
        #[cfg(not(feature = "fts"))]
        {
            let _ = statement;
            Err(LiteError::EngineNotCompiled {
                engine: "fts",
                feature: "fts",
            })
        }
        #[cfg(feature = "fts")]
        {
            let context = DeclarationContext {
                storage: Arc::clone(&self.storage),
                crdt: Arc::clone(&self.crdt),
                strict: Arc::clone(&self.strict),
                #[cfg(feature = "columnar")]
                columnar: Arc::clone(&self.columnar),
                fts: Arc::clone(&self.fts_state),
            };
            let permit = self.fts_state.admit_exclusive().await?;
            let (sender, receiver) = tokio::sync::oneshot::channel();
            // Caller cancellation cannot interrupt a committed declaration's publication.
            crate::runtime::spawn(async move {
                let guard = context.fts.mutation_guard(permit);
                let result = context.execute(statement, guard.permit()).await;
                let result = guard.finish(result);
                if let Err(Err(error)) = sender.send(result) {
                    tracing::error!(%error, "detached SEARCH INDEX declaration returned an error");
                }
            });
            receiver.await.map_err(|error| LiteError::JoinError {
                detail: format!("SEARCH INDEX task ended before its result: {error}; reopen the database before retrying"),
            })?
        }
    }
}

#[cfg(feature = "fts")]
impl<S: StorageEngine> DeclarationContext<S> {
    async fn execute(
        self,
        statement: SearchIndexStatement,
        permit: &TextMutationPermit,
    ) -> Result<QueryResult, LiteError> {
        let (collection, declaration, command) = match statement {
            SearchIndexStatement::Create {
                collection,
                fields,
                analyzer,
                fuzzy,
            } => {
                let manager = self
                    .fts
                    .manager
                    .lock()
                    .map_err(|_| LiteError::LockPoisoned)?;
                if manager.declaration_for(&collection).is_some() {
                    return Err(LiteError::Query(format!(
                        "search index 'fts_{collection}' already exists: drop it before creating another declaration"
                    )));
                }
                drop(manager);
                let declaration = SearchDeclaration {
                    name: format!("fts_{collection}"),
                    fields,
                    analyzer,
                    fuzzy,
                };
                (collection, Some(declaration), "created")
            }
            SearchIndexStatement::Drop { name, if_exists } => {
                let collection = name.strip_prefix("fts_").unwrap_or("");
                let exists = self
                    .fts
                    .manager
                    .lock()
                    .map_err(|_| LiteError::LockPoisoned)?
                    .declaration_for(collection)
                    .is_some_and(|declaration| declaration.name == name);
                if !exists {
                    if if_exists {
                        return Ok(result(format!("search index '{name}' does not exist")));
                    }
                    return Err(LiteError::Query(format!(
                        "search index '{name}' does not exist: use IF EXISTS or its declared name"
                    )));
                }
                (collection.to_string(), None, "dropped")
            }
        };
        if self.columnar.schema(&collection)?.is_some() {
            return Err(LiteError::Unsupported {
                detail: format!(
                    "SEARCH INDEX on columnar collection '{collection}': use a document or strict collection"
                ),
            });
        }
        let record = self
            .fts
            .manager
            .lock()
            .map_err(|_| LiteError::LockPoisoned)?
            .next_declaration_record(&collection, &declaration)?;
        let candidate = build_collection_replacement(
            self.storage.as_ref(),
            self.crdt.as_ref(),
            self.strict.as_ref(),
            self.fts.as_ref(),
            &collection,
            record.clone(),
            permit,
        )
        .await?;
        persist_declaration(self.storage.as_ref(), &collection, &record).await?;
        // No await separates the durable record from synchronous publication.
        self.fts
            .manager
            .lock_or_recover()
            .publish_replacement(candidate)?;
        self.fts.commits.snapshots.bump_structural(&collection);
        Ok(result(format!("search index 'fts_{collection}' {command}")))
    }
}

#[cfg(feature = "fts")]
fn result(message: String) -> QueryResult {
    QueryResult {
        columns: vec!["result".into()],
        rows: vec![vec![Value::String(message)]],
        rows_affected: 0,
        command: None,
    }
}

#[cfg(all(test, feature = "fts", not(target_arch = "wasm32")))]
#[path = "execute_tests.rs"]
mod tests;
