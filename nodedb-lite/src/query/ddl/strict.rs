//! DDL handlers for strict document collection operations.

use nodedb_types::result::QueryResult;
use nodedb_types::value::Value;

use crate::engine::sparse_vector::clear::PreparedSparseClear;
use crate::error::LiteError;
use crate::query::engine::LiteQueryEngine;
use crate::storage::engine::StorageEngine;
use crate::storage::source_commit::PreparedSourcePublication;

use super::parser::parse_strict_schema;

impl<S: StorageEngine> LiteQueryEngine<S> {
    /// Handle: CREATE COLLECTION <name> (<col_defs>) WITH storage = 'strict'
    pub(in crate::query) async fn handle_create_strict(
        &self,
        sql: &str,
        name: &str,
        bitemporal: bool,
    ) -> Result<QueryResult, LiteError> {
        let schema = parse_strict_schema(sql, bitemporal)?;

        self.strict.create_collection(name, schema).await?;

        // Register the new collection in the query engine.
        self.register_strict_collection(name);

        Ok(QueryResult {
            columns: vec!["result".into()],
            rows: vec![vec![Value::String(format!(
                "strict collection '{name}' created"
            ))]],
            rows_affected: 0,
            command: None,
        })
    }

    /// Handle: DROP COLLECTION <name> (for strict collections).
    ///
    /// The drop runs under write admission. The rows, the indexes over
    /// them, and the collection's sparse entries with their source rows go
    /// in one storage batch.
    pub(in crate::query) async fn handle_drop_strict(
        &self,
        name: &str,
    ) -> Result<QueryResult, LiteError> {
        let guard = self.fts_state.admit_mutation().await?;
        let result = self.drop_strict_admitted(name).await;
        guard.finish(result)?;

        Ok(QueryResult {
            columns: vec!["result".into()],
            rows: vec![vec![Value::String(format!(
                "strict collection '{name}' dropped"
            ))]],
            rows_affected: 0,
            command: None,
        })
    }

    async fn drop_strict_admitted(&self, name: &str) -> Result<(), LiteError> {
        let mut sparse =
            PreparedSparseClear::prepare(&self.sparse_state, self.storage.as_ref(), &[name])
                .await?;
        let sparse_writes = sparse.take_writes();
        let strict = &self.strict;
        let dropped = self
            .indexes
            .drop_collection_with(
                &*self.storage,
                &self.fts_state.commits,
                name,
                move || async move {
                    let mut ops = strict.drop_ops(name).await?;
                    ops.extend(sparse_writes);
                    Ok::<_, LiteError>(ops)
                },
            )
            .await;
        match dropped {
            Ok(()) => sparse.publish(),
            Err(error) => return Err(sparse.abort(error)),
        }
        self.strict.forget_collection(name)
    }
}

#[cfg(all(test, not(target_arch = "wasm32")))]
#[path = "strict_history_tests.rs"]
mod strict_history_tests;
