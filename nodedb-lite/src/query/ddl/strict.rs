//! DDL handlers for strict document collection operations.

use nodedb_types::result::QueryResult;
use nodedb_types::value::Value;

use crate::error::LiteError;
use crate::query::engine::LiteQueryEngine;
use crate::storage::engine::StorageEngine;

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
    pub(in crate::query) async fn handle_drop_strict(
        &self,
        name: &str,
    ) -> Result<QueryResult, LiteError> {
        // The rows and the indexes over them go in one storage batch.
        let strict = &self.strict;
        self.indexes
            .drop_collection_with(&*self.storage, &self.fts_state.commits, name, || {
                strict.drop_ops(name)
            })
            .await?;
        self.strict.forget_collection(name)?;

        Ok(QueryResult {
            columns: vec!["result".into()],
            rows: vec![vec![Value::String(format!(
                "strict collection '{name}' dropped"
            ))]],
            rows_affected: 0,
            command: None,
        })
    }
}

#[cfg(all(test, not(target_arch = "wasm32")))]
#[path = "strict_history_tests.rs"]
mod strict_history_tests;
